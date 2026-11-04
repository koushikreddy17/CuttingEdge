"""Vertiport locations, shared by the drone and vertiport simulators.  [US2]

One table so a drone heading to "VP-NORTH" flies to the same coordinates the
VP-NORTH vertiport node reports. Later stories (route optimizer, re-routing)
should read locations from here too.
"""

# id -> (lat, lon, number of landing pads). Inside the Denton, TX box used by the fake drones.
SITES = {
    "VP-NORTH":   (33.240, -97.125, 4),
    "VP-SOUTH":   (33.190, -97.125, 4),
    "VP-EAST":    (33.215, -97.090, 3),
    "VP-WEST":    (33.215, -97.160, 3),
    "VP-CENTRAL": (33.215, -97.125, 6),
}
