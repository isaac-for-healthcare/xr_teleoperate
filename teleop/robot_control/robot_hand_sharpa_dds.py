"""Workstation Sharpa hand client with gateway commands and measured DDS state.

Targets use 22 joint angles in radians. The bridge reports measured joint
angles in degrees on rt/sharpa/{left,right}/state.
"""

import math
import threading
import time

from unitree_sdk2py.core.channel import ChannelSubscriber
from unitree_sdk2py.idl.unitree_hg.msg.dds_ import HandState_

from .sharpa_command import SharpaCommandClient

NUM_JOINTS = 22
TOPIC_STATE = {"left": "rt/sharpa/left/state", "right": "rt/sharpa/right/state"}


class SharpaHandDDSClient:
    """Expose the SharpaWave position interface over gateway commands and DDS feedback."""

    def __init__(self, side: str):
        self.side = side
        self._state_lock = threading.Lock()
        self._state_deg: list = [0.0] * NUM_JOINTS
        self._command = SharpaCommandClient(side)
        try:
            self._command.ping()
            self._sub = ChannelSubscriber(TOPIC_STATE[side], HandState_)
            self._sub.Init(self._on_state, 1)
        except Exception:
            self._command.close()
            raise

    def _on_state(self, msg):
        if msg is None or not msg.motor_state:
            return
        with self._state_lock:
            self._state_deg = [msg.motor_state[i].q for i in range(min(NUM_JOINTS, len(msg.motor_state)))]

    def set_joint_position(self, positions_rad: list, interpolation: bool = False):
        """Send 22 target joint positions in radians and wait for gateway acceptance."""
        self._command.set_positions(positions_rad)

    def close(self):
        self._command.close()

    def get_joint_position_degree(self):
        """Return (error_code=0, list of 22 joint angles in degrees)."""
        with self._state_lock:
            return 0, list(self._state_deg)

    def get_joint_position_rad(self):
        """Return list of 22 joint angles in radians."""
        with self._state_lock:
            return [math.radians(d) for d in self._state_deg]

    def go_neutral(self):
        """Send all joints to zero."""
        self.set_joint_position([0.0] * NUM_JOINTS)


def connect_hand_dds(side: str) -> SharpaHandDDSClient:
    """Create a DDS client for one hand. ChannelFactoryInitialize must be called first."""
    client = SharpaHandDDSClient(side)
    try:
        client.go_neutral()
    except Exception:
        client.close()
        raise
    return client


def disconnect_hand_dds(client: SharpaHandDDSClient):
    """Send neutral command before releasing."""
    if client is None:
        return
    try:
        client.go_neutral()
        time.sleep(0.5)
    finally:
        client.close()
