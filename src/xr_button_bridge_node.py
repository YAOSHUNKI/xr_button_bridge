#!/usr/bin/env python3
"""
xr_button_bridge_node.py

Receive ALL XR controller inputs (buttons, triggers, grips, thumbsticks) from
teleop_hand_and_arm_button.py over UDP and republish them as ROS 2 topics.
Topic names and parameters are configured in a YAML file
(default: xr_button_bridge.yaml next to this script, override with --config).

Payload (little-endian, 42 bytes total): '<10?8f'
    bools  (10): L_trigger, L_squeeze, L_X, L_Y, L_thumbstick,
                 R_trigger, R_squeeze, R_A, R_B, R_thumbstick
    floats  (8): L_trigger(0..1), L_squeeze(0..1), L_stick_x, L_stick_y,
                 R_trigger(0..1), R_squeeze(0..1), R_stick_x, R_stick_y

Trigger on/off is NOT taken from the packet's bool; it is derived from the
analog trigger value with trigger.threshold (default 0.5) and optional hysteresis.

Published topics (names from YAML):
    buttons.*  std_msgs/Bool     edge-triggered (True once on press, False once on release)
    values.*   std_msgs/Float32  continuous at publish_hz
    joy.topic  sensor_msgs/Joy   continuous at publish_hz
If no packet arrives for `timeout` seconds, all inputs are released / zeroed.

cmd_vel (cmd_vel.topic, geometry_msgs/Twist, continuous at cmd_vel.rate):
    right stick -> translation   linear.x  = -R_stick_y * max_linear   (push forward = +x)
                                 linear.y  = -R_stick_x * max_linear   (push left    = +y)
    left stick  -> rotation      angular.z = -L_stick_x * max_angular  (push left    = +yaw, CCW)
    (which stick does what is configurable; zero is published while no packets arrive)

Hold status (reverse direction, ROS -> teleop):
    subscribes hold_status.topic (std_msgs/Float32, e.g. from the MCU) and forwards
    the value to teleop over UDP ('<f', 4 bytes) so it is shown as a red/green HUD in XR.
    Sent on every message and re-sent at 10 Hz while the last message is newer
    than hold_status.timeout.
"""

import argparse
import os
import socket
import struct
import sys
import time

import yaml
import rclpy
from rclpy.node import Node
from rclpy.qos import qos_profile_sensor_data
from std_msgs.msg import Bool, Float32
from sensor_msgs.msg import Joy
from geometry_msgs.msg import Twist


FMT = '<10?8f'
SIZE = struct.calcsize(FMT)

# order == bool block of the payload == Joy.buttons
BUTTON_KEYS = [
    'left_trigger', 'left_squeeze', 'left_x', 'left_y', 'left_thumbstick',
    'right_trigger', 'right_squeeze', 'right_a', 'right_b', 'right_thumbstick',
]
# order == float block of the payload == Joy.axes
VALUE_KEYS = [
    'left_trigger', 'left_squeeze', 'left_stick_x', 'left_stick_y',
    'right_trigger', 'right_squeeze', 'right_stick_x', 'right_stick_y',
]
# button index -> value index used for threshold-based on/off
TRIGGER_MAP = {BUTTON_KEYS.index('left_trigger'):  VALUE_KEYS.index('left_trigger'),
               BUTTON_KEYS.index('right_trigger'): VALUE_KEYS.index('right_trigger')}

PACKAGE_NAME = 'xr_button_bridge'
CONFIG_NAME = 'xr_button_bridge.yaml'


def config_candidates():
    """Search order when --config is not given."""
    cands = []
    try:
        from ament_index_python.packages import get_package_share_directory
        share = get_package_share_directory(PACKAGE_NAME)
        cands += [os.path.join(share, 'config', CONFIG_NAME), os.path.join(share, CONFIG_NAME)]
    except Exception:
        pass
    here = os.path.dirname(os.path.realpath(__file__))
    cands += [os.path.join(here, CONFIG_NAME), os.path.join(os.getcwd(), CONFIG_NAME)]
    return cands


def _topics(entry):
    """YAML entry -> list of topic names (str / list / null)."""
    if entry is None:
        return []
    if isinstance(entry, str):
        return [entry] if entry.strip() else []
    if isinstance(entry, (list, tuple)):
        return [t for t in entry if isinstance(t, str) and t.strip()]
    raise ValueError(f'invalid topic entry: {entry!r}')


def load_config(path):
    with open(path, 'r') as f:
        cfg = yaml.safe_load(f) or {}
    for sect, keys in (('buttons', BUTTON_KEYS), ('values', VALUE_KEYS)):
        unknown = set((cfg.get(sect) or {}).keys()) - set(keys)
        if unknown:
            raise ValueError(f'unknown key(s) in "{sect}": {sorted(unknown)} (valid: {keys})')
    return cfg


class XrButtonBridge(Node):
    def __init__(self, cfg, host=None, port=None):
        super().__init__('xr_button_bridge')

        udp = cfg.get('udp') or {}
        host = host if host is not None else udp.get('host', '0.0.0.0')
        port = port if port is not None else int(udp.get('port', 9870))
        qos = int(cfg.get('qos_depth', 10))
        publish_hz = float(cfg.get('publish_hz', 30.0))
        self.timeout = float(cfg.get('timeout', 0.5))
        trig = cfg.get('trigger') or {}
        self.trig_on = float(trig.get('threshold', 0.5))
        self.trig_off = self.trig_on - float(trig.get('hysteresis', 0.0))

        btn_cfg = cfg.get('buttons') or {}
        val_cfg = cfg.get('values') or {}
        joy_cfg = cfg.get('joy') or {}

        # button index -> list of publishers
        self.pub_buttons = [[self.create_publisher(Bool, t, qos) for t in _topics(btn_cfg.get(k))]
                            for k in BUTTON_KEYS]
        self.pub_values = [[self.create_publisher(Float32, t, qos) for t in _topics(val_cfg.get(k))]
                           for k in VALUE_KEYS]
        joy_topics = _topics(joy_cfg.get('topic', '/xr/joy'))
        self.pub_joy = [self.create_publisher(Joy, t, qos) for t in joy_topics]
        self.joy_frame = str(joy_cfg.get('frame_id', 'xr_controller'))

        for k, pubs in zip(BUTTON_KEYS, self.pub_buttons):
            self.get_logger().info(f'button {k:17s} -> {[p.topic_name for p in pubs] or "(disabled)"}')
        for k, pubs in zip(VALUE_KEYS, self.pub_values):
            self.get_logger().info(f'value  {k:17s} -> {[p.topic_name for p in pubs] or "(disabled)"}')
        self.get_logger().info(f'joy                      -> {joy_topics or "(disabled)"}')

        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((host, port))
        self.sock.setblocking(False)
        self.get_logger().info(
            f'listening on UDP {host}:{port} (fmt={FMT}, size={SIZE}), '
            f'trigger on>={self.trig_on:.2f} off<{self.trig_off:.2f}, '
            f'{publish_hz:.1f} Hz, timeout {self.timeout:.2f}s'
        )

        self._buttons = [False] * len(BUTTON_KEYS)
        self._values = [0.0] * len(VALUE_KEYS)
        self._last_rx = None
        self._stale = True
        self._last_src_ip = None   # IP the controller packets come from (= teleop host)

        # ---- cmd_vel: sticks -> geometry_msgs/Twist ----
        cv = cfg.get('cmd_vel') or {}
        cv_topics = _topics(cv.get('topic', '/cmd_vel'))
        self.pub_cmd_vel = [self.create_publisher(Twist, t, qos) for t in cv_topics]
        self.cv_max_lin = float(cv.get('max_linear', 0.3))
        self.cv_max_ang = float(cv.get('max_angular', 0.3))
        self.cv_deadzone = float(cv.get('deadzone', 0.05))
        lin_side = str(cv.get('linear_stick', 'right'))
        ang_side = str(cv.get('angular_stick', 'left'))
        for name, side in (('linear_stick', lin_side), ('angular_stick', ang_side)):
            if side not in ('left', 'right'):
                raise ValueError(f'cmd_vel.{name} must be "left" or "right", got {side!r}')
        self.cv_lin_ix = VALUE_KEYS.index(f'{lin_side}_stick_x')
        self.cv_lin_iy = VALUE_KEYS.index(f'{lin_side}_stick_y')
        self.cv_ang_ix = VALUE_KEYS.index(f'{ang_side}_stick_x')
        if self.pub_cmd_vel:
            self.create_timer(1.0 / float(cv.get('rate', 50.0)), self._publish_cmd_vel)
        self.get_logger().info(
            f'cmd_vel -> {cv_topics or "(disabled)"}: translation={lin_side} stick, rotation={ang_side} stick, '
            f'max {self.cv_max_lin:.2f} m/s / {self.cv_max_ang:.2f} rad/s, deadzone {self.cv_deadzone:.2f}')

        # ---- hold status: ROS topic -> UDP -> teleop HUD ----
        hs = cfg.get('hold_status') or {}
        self.hs_topic = hs.get('topic', '/hold_status')
        self.hs_host = str(hs.get('udp_host', 'auto'))
        self.hs_port = int(hs.get('udp_port', 9871))
        self.hs_timeout = float(hs.get('timeout', 2.0))
        self._hs_value = None
        self._hs_stamp = 0.0
        self._hs_logged = False
        if self.hs_topic:
            # sensor_data QoS (best effort) also matches reliable publishers, and is required for
            # best-effort publishers such as micro-ROS
            self.create_subscription(Float32, self.hs_topic, self._on_hold_status, qos_profile_sensor_data)
            self.hs_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self.hs_sock.setblocking(False)
            self.create_timer(0.1, self._resend_hold_status)
            self.get_logger().info(
                f'hold status {self.hs_topic} -> UDP {self.hs_host}:{self.hs_port} '
                f'(auto = source IP of controller packets, fallback 127.0.0.1)')

        self.create_timer(0.005, self._poll)                # 200 Hz UDP drain + edges
        self.create_timer(1.0 / publish_hz, self._publish)  # continuous stream

    def _poll(self):
        latest = None
        while True:
            try:
                data, src = self.sock.recvfrom(128)
            except BlockingIOError:
                break
            except Exception as e:
                self.get_logger().warn(f'recvfrom failed: {e}')
                break
            if len(data) != SIZE:
                self.get_logger().warn(
                    f'ignoring packet of unexpected size {len(data)} (expected {SIZE})',
                    throttle_duration_sec=2.0)
                continue
            latest = data
            self._last_src_ip = src[0]

        now = time.monotonic()
        if latest is not None:
            raw = struct.unpack(FMT, latest)
            buttons = [bool(v) for v in raw[:10]]
            values = [float(v) for v in raw[10:]]
            # trigger on/off from analog value with threshold (+ hysteresis)
            for bi, vi in TRIGGER_MAP.items():
                thr = self.trig_off if self._buttons[bi] else self.trig_on
                buttons[bi] = values[vi] >= thr
            self._update(buttons, values)
            self._last_rx = now
            if self._stale:
                self.get_logger().info('receiving controller data')
                self._stale = False
        elif not self._stale and self._last_rx is not None and now - self._last_rx > self.timeout:
            self.get_logger().warn(f'no packet for {self.timeout:.2f}s -> releasing all inputs')
            self._update([False] * len(BUTTON_KEYS), [0.0] * len(VALUE_KEYS))
            self._stale = True

    def _update(self, buttons, values):
        # edge detection: publish only when a button state changes
        for i, (new, old) in enumerate(zip(buttons, self._buttons)):
            if new != old:
                msg = Bool(data=new)
                for pub in self.pub_buttons[i]:
                    pub.publish(msg)
                self.get_logger().info(f'{BUTTON_KEYS[i]} {"pressed" if new else "released"}')
        self._buttons = buttons
        self._values = values

    def _dz(self, v):
        """deadzone with rescaling so that output is continuous and reaches 1.0 at full stick"""
        v = max(-1.0, min(1.0, v))
        dz = self.cv_deadzone
        if abs(v) <= dz:
            return 0.0
        return (abs(v) - dz) / (1.0 - dz) * (1.0 if v > 0 else -1.0)

    def _publish_cmd_vel(self):
        v = self._values  # zeroed automatically when packets time out
        msg = Twist()
        # "+ 0.0" turns -0.0 into 0.0 (cosmetic for `ros2 topic echo`)
        msg.linear.x = -self._dz(v[self.cv_lin_iy]) * self.cv_max_lin + 0.0
        msg.linear.y = -self._dz(v[self.cv_lin_ix]) * self.cv_max_lin + 0.0
        msg.angular.z = -self._dz(v[self.cv_ang_ix]) * self.cv_max_ang + 0.0
        for pub in self.pub_cmd_vel:
            pub.publish(msg)

    def _hold_status_dest(self):
        if self.hs_host.lower() == 'auto':
            return (self._last_src_ip or '127.0.0.1', self.hs_port)
        return (self.hs_host, self.hs_port)

    def _send_hold_status(self):
        try:
            self.hs_sock.sendto(struct.pack('<f', self._hs_value), self._hold_status_dest())
        except Exception as e:
            self.get_logger().warn(f'hold status send failed: {e}', throttle_duration_sec=2.0)

    def _on_hold_status(self, msg):
        self._hs_value = float(msg.data)
        self._hs_stamp = time.monotonic()
        if not self._hs_logged:
            self.get_logger().info(f'receiving {self.hs_topic} ({self._hs_value:.3f}) -> {self._hold_status_dest()}')
            self._hs_logged = True
        self._send_hold_status()

    def _resend_hold_status(self):
        if self._hs_value is not None and time.monotonic() - self._hs_stamp <= self.hs_timeout:
            self._send_hold_status()

    def _publish(self):
        if self.pub_joy:
            joy = Joy()
            joy.header.stamp = self.get_clock().now().to_msg()
            joy.header.frame_id = self.joy_frame
            joy.axes = list(self._values)
            joy.buttons = [int(b) for b in self._buttons]
            for pub in self.pub_joy:
                pub.publish(joy)
        for v, pubs in zip(self._values, self.pub_values):
            if pubs:
                msg = Float32(data=v)
                for pub in pubs:
                    pub.publish(msg)

    def destroy_node(self):
        try:
            self.sock.close()
        except Exception:
            pass
        super().destroy_node()


def main(argv=None):
    parser = argparse.ArgumentParser(description='XR controller (all inputs) UDP -> ROS 2 bridge')
    parser.add_argument('--config', type=str, default=None,
                        help='YAML config file (default: share/xr_button_bridge/config/'
                             'xr_button_bridge.yaml, then next to this script, then cwd)')
    parser.add_argument('--host', type=str, default=None, help='override udp.host in YAML')
    parser.add_argument('--port', type=int, default=None, help='override udp.port in YAML')
    args, ros_argv = parser.parse_known_args(argv if argv is not None else sys.argv[1:])

    if args.config is None:
        tried = config_candidates()
        args.config = next((c for c in tried if os.path.isfile(c)), None)
        if args.config is None:
            sys.exit('xr_button_bridge: config file not found. Tried:\n  ' + '\n  '.join(tried)
                     + '\nInstall it to share/xr_button_bridge/config/ or pass --config <path>.')
    cfg = load_config(args.config)

    rclpy.init(args=ros_argv)
    node = XrButtonBridge(cfg, host=args.host, port=args.port)
    node.get_logger().info(f'config: {os.path.abspath(args.config)}')
    try:
        rclpy.spin(node)
    except KeyboardInterrupt:
        pass
    finally:
        node.destroy_node()
        try:
            rclpy.shutdown()
        except Exception:
            pass


if __name__ == '__main__':
    main()

