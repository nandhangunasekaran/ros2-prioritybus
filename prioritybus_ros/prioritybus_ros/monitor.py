"""Live side-by-side table of PriorityBus stats (one column group per bus)."""
import functools
import json
import sys

import rclpy
from rclpy.node import Node
from std_msgs.msg import String

RED = '\033[31m'
GREEN = '\033[32m'
BOLD = '\033[1m'
RESET = '\033[0m'
CLEAR = '\033[2J\033[H'          # clear screen + cursor to top-left
STARVED_MS = 500.0               # no delivery for > 0.5 s = starved
HARD_MS = 20.0                   # topics with deadline <= 20 ms must not be late


def paint(text, color):
    return color + text + RESET


class Monitor(Node):

    def __init__(self):
        super().__init__('monitor')
        self.buses = self.declare_parameter('buses', ['/strict', '/aging']).value
        self.latest = {}                         # prefix -> last stats dict
        for prefix in self.buses:
            self.create_subscription(
                String, prefix + '/stats',
                functools.partial(self.on_stats, prefix), 10)
        self.create_timer(1.0, self.draw)

    def on_stats(self, prefix, msg):
        self.latest[prefix] = json.loads(msg.data)

    def draw(self):
        out = [CLEAR + paint('PriorityBus monitor', BOLD)]
        snaps = [self.latest.get(p) for p in self.buses]
        ref = next((s for s in snaps if s), None)
        if ref is None:
            waiting = ', '.join(p + '/stats' for p in self.buses)
            out.append(f'waiting for {waiting} ...')
            self.show(out)
            return

        out.append(f"t = {ref['t']:.0f} s   link = {ref['link_MBps']:.1f} MB/s   "
                   f'starved = no delivery for > {STARVED_MS:.0f} ms\n')

        # header: one group of 3 columns per bus
        line1 = f"{'':<20}{'':>5}"
        line2 = f"{'topic':<20}{'prio':>5}"
        for p in self.buses:
            line1 += f"   {p.strip('/') + ' bus':^24}"
            line2 += f"   {'p99 ms':>8}{'gap ms':>8}{'drop':>8}"
        out += [line1, line2, '-' * len(line2)]

        # one row per topic
        for i, row in enumerate(ref['topics']):
            line = f"{row['name']:<20}{row['priority']:>5}"
            for s in snaps:
                if s is None:
                    line += f"   {'-':>8}{'-':>8}{'-':>8}"
                    continue
                r = s['topics'][i]
                p99 = f"{r['lat_p99_ms']:.1f}" if 'lat_p99_ms' in r else '-'
                gap = f"{r['max_gap_ms']:>8.0f}"
                if r['max_gap_ms'] > STARVED_MS:
                    gap = paint(gap, RED)
                line += f"   {p99:>8}{gap}{r['dropped']:>8}"
            out.append(line)

        # verdict per bus
        out.append('')
        for p, s in zip(self.buses, snaps):
            if s is None:
                continue
            bad = []
            for r in s['topics']:
                if r['max_gap_ms'] > STARVED_MS:
                    bad.append(r['name'] + ' starved')
                elif (r['deadline_ms'] <= HARD_MS
                      and r.get('lat_p99_ms', 0) > r['deadline_ms']):
                    bad.append(r['name'] + ' late')
            verdict = paint(', '.join(bad), RED) if bad else paint('OK', GREEN)
            out.append(f"{p.strip('/') + ' bus':<12} {s['policy']:<18} {verdict}")
        self.show(out)

    def show(self, lines):
        sys.stdout.write('\n'.join(lines) + '\n')
        sys.stdout.flush()


def main(args=None):
    rclpy.init(args=args)
    node = Monitor()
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
