from setuptools import find_packages, setup

package_name = 'prioritybus_core'

setup(
    name=package_name,
    version='0.0.0',
    packages=find_packages(exclude=['test']),
    data_files=[
        ('share/ament_index/resource_index/packages',
            ['resource/' + package_name]),
        ('share/' + package_name, ['package.xml']),
        ('share/' + package_name + '/scenarios', ['scenarios/warehouse_amr.json']),
    ],
    install_requires=['setuptools'],
    zip_safe=True,
    maintainer='nandhan',
    maintainer_email='nandhangunasekaran@users.noreply.github.com',
    description='PriorityBus core: ring buffer, binary heap and starvation-free schedulers',
    license='MIT',
    extras_require={
        'test': [
            'pytest',
        ],
    },
    entry_points={
        'console_scripts': [
        ],
    },
)
