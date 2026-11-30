"""Shared settings for optional motion policies in capacity fixtures."""

MAX_TICK_VELOCITY_WAIT_MS = 50
TICK_VELOCITY_WAIT_FLAG = "--sticky-motion-tick-velocity-max-wait-ms"
TICK_VELOCITY_WAIT_FIELD = "sticky_motion_tick_velocity_max_wait"


def add_tick_velocity_wait_argument(parser):
    parser.add_argument(TICK_VELOCITY_WAIT_FLAG, type=int, choices=range(1, MAX_TICK_VELOCITY_WAIT_MS + 1),
                        default=0, metavar=f"1–{MAX_TICK_VELOCITY_WAIT_MS}",
                        help="set the maximum in-Tick velocity queue wait in milliseconds")


def tick_velocity_max_wait_ns(tick_velocity, wait_ms):
    if type(wait_ms) is not int or not 0 <= wait_ms <= MAX_TICK_VELOCITY_WAIT_MS:
        raise ValueError(f"{TICK_VELOCITY_WAIT_FLAG} must be an integer from 1 to {MAX_TICK_VELOCITY_WAIT_MS}")
    if wait_ms and not tick_velocity:
        raise ValueError(f"{TICK_VELOCITY_WAIT_FLAG} requires --sticky-motion-tick-velocity")
    return wait_ms * 1_000_000
