"""Sensor sim + two buses (strict vs aging) fed the exact same input."""
from launch import LaunchDescription
from launch.actions import DeclareLaunchArgument
from launch.substitutions import LaunchConfiguration
from launch_ros.actions import Node


def bus(policy):
    return Node(
        package='prioritybus_ros', executable='priority_bus',
        name=policy + '_bus', output='screen',
        parameters=[{
            'policy': policy,
            'out_prefix': '/' + policy,
            'load': LaunchConfiguration('load'),
            'alpha': LaunchConfiguration('alpha'),
            'log_stats': False,
        }])


def generate_launch_description():
    return LaunchDescription([
        DeclareLaunchArgument('load', default_value='1.5'),
        DeclareLaunchArgument('alpha', default_value='10.0'),
        Node(package='prioritybus_ros', executable='sensor_sim', output='screen'),
        bus('strict'),
        bus('aging'),
    ])
