import array
import math

from nav_msgs.msg import Odometry
import rclpy
from rclpy.node import Node
from sensor_msgs.msg import Image, Imu, PointCloud2, PointField


def make_cloud(n_points):
    """Build one PointCloud2 (Velodyne-style) with n_points, filled with zeros."""
    msg = PointCloud2()
    msg.header.frame_id = 'velodyne'
    msg.height = 1                     # unordered cloud = 1 row
    msg.width = n_points               # number of points in that row
    msg.fields = [
        PointField(name='x',         offset=0,  datatype=PointField.FLOAT32, count=1),
        PointField(name='y',         offset=4,  datatype=PointField.FLOAT32, count=1),
        PointField(name='z',         offset=8,  datatype=PointField.FLOAT32, count=1),
        PointField(name='intensity', offset=12, datatype=PointField.FLOAT32, count=1),
        PointField(name='ring',      offset=16, datatype=PointField.UINT16,  count=1),
        PointField(name='time',      offset=18, datatype=PointField.FLOAT32, count=1),
    ]
    msg.is_bigendian = False
    msg.point_step = 22                # bytes per point (4+4+4+4+2+4)
    msg.row_step = msg.point_step * n_points
    msg.is_dense = True                # no NaN points
    msg.data = array.array('B', bytes(msg.row_step))
    return msg


class SensorSim(Node):
    def __init__(self):
        super().__init__('sensor_sim')

        # --- publishers ---
        self.pub_imu = self.create_publisher(Imu, '/imu/data', 10)
        self.pub_odo = self.create_publisher(Odometry, '/odom', 10)
        self.pub_cam = self.create_publisher(Image, '/camera/image_raw', 10)
        self.pub_lidar = self.create_publisher(PointCloud2, '/velodyne_points', 10)

        # --- IMU (reused every tick) ---
        self.imu = Imu()
        self.imu.header.frame_id = 'base_link'
        self.imu.linear_acceleration.z = 9.81

        # --- Odometry ---
        self.odo = Odometry()
        self.odo.header.frame_id = 'odom'
        self.odo.child_frame_id = 'base_link'

        # --- Camera: 640x480 RGB = 921,600 bytes ---
        self.img = Image()
        self.img.header.frame_id = 'camera'
        self.img.height = 480
        self.img.width = 640
        self.img.encoding = 'rgb8'
        self.img.step = 640 * 3
        self.img.data = array.array('B', bytes(640 * 480 * 3))

        # --- LiDAR: normal scan and "dual-return" burst scan ---
        self.cloud_single = make_cloud(28800)   # 633,600 B
        self.cloud_dual = make_cloud(57600)     # 1,267,200 B
        self.lidar_tick = 0

        # --- timers ---
        self.t0 = self.get_clock().now()
        self.create_timer(1.0 / 400.0, self.on_imu)
        self.create_timer(1.0 / 50.0, self.on_odo)
        self.create_timer(1.0 / 30.0, self.on_cam)
        self.create_timer(1.0 / 20.0, self.on_lidar)

        self.get_logger().info(
            'sensor_sim up: /imu/data 400Hz, /odom 50Hz, '
            '/camera/image_raw 30Hz, /velodyne_points 10Hz (20Hz bursts)')

    def now_and_t(self):
        now = self.get_clock().now()
        return now, (now - self.t0).nanoseconds * 1e-9

    def bursting(self, t):
        # first burst at t = 4 s, lasts 2 s, repeats every 10 s
        return t >= 4.0 and ((t - 4.0) % 10.0) < 2.0

    def on_imu(self):
        now, t = self.now_and_t()
        yaw = 0.2 * (1 - math.cos(t))
        self.imu.header.stamp = now.to_msg()
        self.imu.orientation.z = math.sin(yaw / 2)
        self.imu.orientation.w = math.cos(yaw / 2)
        self.imu.angular_velocity.z = 0.2 * math.sin(t)
        self.pub_imu.publish(self.imu)

    def on_odo(self):
        now, t = self.now_and_t()
        self.odo.header.stamp = now.to_msg()
        self.odo.pose.pose.position.x = 0.5 * t
        self.odo.twist.twist.linear.x = 0.5
        self.pub_odo.publish(self.odo)

    def on_cam(self):
        now, _ = self.now_and_t()
        self.img.header.stamp = now.to_msg()
        self.pub_cam.publish(self.img)

    def on_lidar(self):
        self.lidar_tick += 1
        now, t = self.now_and_t()
        burst = self.bursting(t)

        # timer runs at 20 Hz; outside bursts skip every other tick -> 10 Hz
        if not burst and self.lidar_tick % 2 == 1:
            return

        msg = self.cloud_dual if burst else self.cloud_single
        msg.header.stamp = now.to_msg()
        self.pub_lidar.publish(msg)


def main(args=None):
    rclpy.init(args=args)
    node = SensorSim()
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
