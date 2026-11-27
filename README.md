# ros2-prioritybus

[![CI](https://github.com/nandhangunasekaran/ros2-prioritybus/actions/workflows/ci.yml/badge.svg)](https://github.com/nandhangunasekaran/ros2-prioritybus/actions/workflows/ci.yml)

A ROS 2 (Jazzy) message broker that keeps every sensor topic alive when the robot's link is too slow for all of them.

A mobile robot's sensors produce **34 MB/s** (IMU, odometry, LiDAR, camera). Over a **22.8 MB/s** link, something has to wait. Plain priority sends the IMU on time but **starves the camera for 2.3 s** whenever the LiDAR bursts. PriorityBus uses **priority with aging**: the IMU still meets its 5 ms deadline, and no topic waits more than about 270 ms.

![Live monitor: strict priority vs priority + aging on the same sensor data](docs/monitor.png)

*Both buses get the exact same messages. Strict priority (left) starves the camera; aging (right) does not.*

## How it works

```mermaid
flowchart LR
    S["sensor_sim<br/>IMU 400 Hz, odom 50 Hz<br/>LiDAR 10 Hz (20 Hz bursts)<br/>camera 30 Hz"] -->|"34 MB/s"| RB
    subgraph BUS["priority_bus node"]
        direction LR
        RB["ring buffer per topic<br/>(KEEP_LAST depth)"] --> H["min-heap over topics<br/>(aging key)"] --> L["emulated link<br/>22.8 MB/s, 64 KB fragments"]
    end
    L --> O["/bus/... relayed topics"]
    BUS --> M["monitor (live table)"]
```

| Piece | What it does | Cost |
|---|---|---|
| **Ring buffer** per topic | Fixed-size circular buffer, overwrite-oldest. Same behaviour as ROS 2 `KEEP_LAST(depth)`. | O(1) push/pop, no allocation |
| **Binary min-heap** over topics | Picks the topic to serve next. Written from scratch, with lazy deletion (versioned entries) instead of decrease-key. | O(log k) per change, O(1) peek |
| **Aging key** | Effective priority `p + α·(now − waiting_since)`. Ranking by it is the same as ranking by `α·waiting_since − p`, which does not depend on `now`, so the heap never needs re-keying between events. | no O(k) rescans |
| **Fragmentation** | Large messages go out in 64 KB fragments, and the scheduler is asked again before every fragment, so an IMU sample waits behind at most one fragment (≈ 2.9 ms), not a whole 922 KB image. | |
| **Transmit slot** | A message that starts sending is moved out of its ring buffer, so it cannot be evicted half-sent. Without this, goodput collapsed from 22.7 to 0.6 MB/s at 1.5× overload (eviction livelock). | |

A low-priority topic overtakes a higher one once it has been waiting `(p_high − p_low) / α` seconds longer. With α = 10, the camera (p = 3) overtakes the LiDAR (p = 5) after 0.2 s of extra waiting.

## Results

Warehouse robot scenario, link 1.5× too slow (34.15 MB/s offered, 22.8 MB/s link), LiDAR burst to 20 Hz dual-return.

**Policy comparison** (discrete-event simulation, 5 runs × 10 s):

| Policy | IMU p99 latency | IMU late (> 5 ms) | Camera longest gap | Verdict |
|---|---|---|---|---|
| FIFO | 174 ms | 99.8 % | 175 ms | IMU late |
| Strict priority | 2.86 ms | 0 % | **2,209 ms** | camera starved |
| EDF | 94 ms | 24.2 % | 2,104 ms | IMU late, camera starved |
| **Priority + aging** | **2.86 ms** | **0 %** | **275 ms** | OK |

**Same result in three settings:**

| Camera longest gap | Simulation | Real-time broker (threads) | ROS 2 nodes |
|---|---|---|---|
| Strict priority | 2,209 ms | 2,235 ms | 2,299 ms |
| Priority + aging | 275 ms | 271 ms | 269 ms |

The real-time broker and the ROS 2 nodes reuse the simulator's scheduler code unchanged; only the clock differs. ROS numbers were measured on a laptop running all nodes at once (sensor sim + two buses).

## Run it

Needs ROS 2 Jazzy (Ubuntu 24.04).

```bash
mkdir -p ~/pb_ws/src && cd ~/pb_ws/src
git clone https://github.com/nandhangunasekaran/ros2-prioritybus.git
cd ~/pb_ws
rosdep install --from-paths src --ignore-src -y
colcon build --symlink-install
source install/setup.bash
```

**Side-by-side comparison** (strict vs aging on the same data):

```bash
ros2 launch prioritybus_ros compare.launch.py     # terminal 1 (options: load:=2 alpha:=100)
ros2 run prioritybus_ros monitor                  # terminal 2
```

**One bus:**

```bash
ros2 run prioritybus_ros sensor_sim
ros2 run prioritybus_ros priority_bus --ros-args -p policy:=strict -p load:=2
```

| Parameter | Default | Meaning |
|---|---|---|
| `policy` | `aging` | `fifo`, `strict`, `edf` or `aging` |
| `alpha` | `10.0` | aging rate, priority points per second of waiting |
| `load` | `1.5` | offered load ÷ link speed (> 1 means overload) |
| `out_prefix` | `/bus` | relayed topics appear as `<prefix>/imu/data` etc.; stats on `<prefix>/stats` |
| `log_stats` | `true` | print one status line per second |

**Without ROS** (only Python + numpy):

```bash
cd prioritybus_core
python3 demo.py --no-plot                          # 4-policy simulation table
python3 -m prioritybus.replay --policy strict      # 10 s real-time replay
```

## Tests

```bash
colcon test --packages-select prioritybus_core prioritybus_ros
colcon test-result --verbose
```

14 unit tests (ring buffer against a reference model, heap against `heapq`, strict vs aging behaviour, the transmit slot, message conservation in the simulator, and the real-time broker's link speed and starvation behaviour) plus the ROS style linters. CI runs them on every push, then launches the full system in a `ros:jazzy` container and checks both buses publish stats.

## Layout

```
prioritybus_core/          pure Python, no ROS imports
  prioritybus/             ring_buffer, binary_heap, schedulers, simulator, broker, replay
  scenarios/               warehouse_amr.json (rates, sizes, priorities, deadlines, bursts)
  test/
  demo.py
prioritybus_ros/
  prioritybus_ros/         sensor_sim, priority_bus, monitor nodes
  launch/                  compare.launch.py
```

## Limitations

- **The link is emulated** (a thread that sleeps per fragment), not a real network or DDS transport setting.
- **Sensor data is synthetic**: correct message types, sizes and rates, zero-filled payloads.
- **Python**: the broker's receive and link threads share the GIL, which causes rare IMU gaps of 15–20 ms on a busy laptop. A C++ (`rclcpp`) broker would remove this.

## Background

The scheduling core started as a group assignment for the Data Structures & Algorithms course at Symbiosis Institute of Technology, Pune (2026). The ROS 2 work (real-time broker, nodes, launch file, monitor and CI) was built afterwards by Nandhan Gunasekaran.

## License

MIT
