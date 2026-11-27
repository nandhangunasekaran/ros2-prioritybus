"""PriorityBus ROS 2 node: relays sensor topics over an emulated slow link."""
import functools
import json
import os

from ament_index_python.packages import get_package_share_directory
from nav_msgs.msg import Odometry
from prioritybus import load_scenario, nominal_load_Bps, RealTimeBroker
from rcl_interfaces.msg import ParameterDescriptor
import rclpy
from rclpy.node import Node
from rclpy.qos import QoSProfile
from sensor_msgs.msg import Image, Imu, PointCloud2
from std_msgs.msg import String

# which ROS message type each scenario topic carries
MSG_TYPES = {
    '/imu/data': Imu,
    '/odom': Odometry,
    '/velodyne_points': PointCloud2,
    '/camera/image_raw': Image,
}


def default_scenario():
    share = get_package_share_directory('prioritybus_core')
    return os.path.join(share, 'scenarios', 'warehouse_amr.json')


class PriorityBus(Node):

    def __init__(self):
        super().__init__('priority_bus')

        # --- parameters (change with: --ros-args -p policy:=strict) ---
        num = ParameterDescriptor(dynamic_typing=True)   # accept 2 as well as 2.0
        policy = self.declare_parameter('policy', 'aging').value
        alpha = float(self.declare_parameter('alpha', 10.0, num).value)
        load = float(self.declare_parameter('load', 1.5, num).value)
        out_prefix = self.declare_parameter('out_prefix', '/bus').value
        scenario = self.declare_parameter('scenario', default_scenario()).value
        self.log_stats = self.declare_parameter('log_stats', True).value

        # --- topics, priorities, depths, deadlines come from the scenario ---
        sc = load_scenario(scenario)
        specs = sc['topic_specs']
        link_Bps = nominal_load_Bps(specs) / load
        kw = {'alpha': alpha} if policy == 'aging' else {}

        # --- output side: one relay publisher per topic, e.g. /bus/imu/data ---
        self.relay_pubs = [
            self.create_publisher(MSG_TYPES[s.name], out_prefix + s.name, 10)
            for s in specs
        ]

        # --- the broker: your schedulers + the emulated link thread ---
        self.broker = RealTimeBroker(
            specs, policy=policy, link_Bps=link_Bps,
            frag_bytes=sc['fragment_bytes'], deliver=self.on_deliver, **kw)

        # --- input side: raw=True gives serialized bytes (no decoding) ---
        for ti, s in enumerate(specs):
            self.create_subscription(
                MSG_TYPES[s.name], s.name,
                functools.partial(self.on_input, ti),
                QoSProfile(depth=10), raw=True)

        # --- stats: JSON on /bus/stats once per second ---
        self.pub_stats = self.create_publisher(String, out_prefix + '/stats', 10)
        self.create_timer(1.0, self.on_stats)

        self.broker.start()
        self.get_logger().info(
            f'policy={self.broker.sched.name} load={load} '
            f'link={link_Bps / 1e6:.1f} MB/s -> {out_prefix}/...')

    def on_input(self, ti, data):
        # runs in the executor thread for every incoming sensor message
        self.broker.submit(ti, data)

    def on_deliver(self, msg):
        # runs in the link thread when the last fragment has been sent
        self.relay_pubs[msg.topic].publish(msg.payload)

    def on_stats(self):
        snap = self.broker.snapshot()
        self.pub_stats.publish(String(data=json.dumps(snap)))
        if not self.log_stats:
            return
        parts = []
        for r in snap['topics']:
            short = r['name'].split('/')[1]          # '/camera/image_raw' -> 'camera'
            parts.append(f"{short} gap {r['max_gap_ms']:.0f}ms drop {r['dropped']}")
        self.get_logger().info(' | '.join(parts))

    def destroy_node(self):
        self.broker.stop()
        super().destroy_node()


def main(args=None):
    rclpy.init(args=args)
    node = PriorityBus()
    try:
        rclpy.spin(node)
    except KeyboardInterrupt:
        pass
    finally:
        node.destroy_node()
        if rclpy.ok():
            rclpy.shutdown()


if __name__ == '__main__':
    main()
