# galil_capture.py - Send motion commands to a Galil controller and capture the position and torque data,
# then plot it.

import argparse
import csv
import json
import math
import os
import signal
import sys
import time
from dataclasses import dataclass, field
from typing import List, Optional, Tuple

import numpy as np

try:
    from scipy.optimize import minimize
except ImportError:
    sys.exit("scipy is required: pip install scipy")

import gclib


# --------------------------------------------------------------------------
# Raw command templates. Centralized here so they're easy to audit/adjust
# against your Command Reference before running on hardware.
# --------------------------------------------------------------------------
class Cmds:
    SET_KP = "KP{ax}={v}"
    SET_KI = "KI{ax}={v}"
    SET_KD = "KD{ax}={v}"
    QUERY_KP = "MG _KP{ax}"
    QUERY_KI = "MG _KI{ax}"
    QUERY_KD = "MG _KD{ax}"
    QUERY_TL = "MG _TL{ax}"
    QUERY_ER = "MG _ER{ax}"
    QUERY_OE = "MG _OE{ax}"
    MOTOR_ON = "SH {ax}"
    MOTOR_OFF = "MO {ax}"
    SET_PR = "PR{ax}={v}"
    BEGIN = "BG {ax}"
    STOP = "ST {ax}"
    QUERY_MOVING = "MG _BG{ax}"       # 1 while moving, 0 when done
    QUERY_POS = "MG _TP{ax}"          # encoder position
    QUERY_ERR = "MG _TE{ax}"          # following error
    QUERY_TC = "TC 1"                 # error code + message of last error


# --------------------------------------------------------------------------
# Config
# --------------------------------------------------------------------------
@dataclass
class TuneConfig:
    axis: str = "A"
    move_sizes: List[int] = field(default_factory=lambda: [1000, 10000, 100000])
    sample_dt: float = 0.005          # host-side polling period, seconds
    max_trial_time: float = 8.0       # abort a trial if it runs this long
    settle_tol_counts: float = 5.0    # position error considered "settled"
    settle_hold_time: float = 0.2     # must stay within tol this long
    rest_time: float = 0.3            # dwell between trials
    gain_bound_mult: float = 2.0      # search bounds = baseline * [1/mult, mult]
    maxiter: int = 30
    both_directions: bool = True
    err_abort_margin: float = 0.85    # abort trial if |TE| exceeds margin*ER
    outdir: str = "tuning_results"

class SafetyAbort(Exception):
    pass

# --------------------------------------------------------------------------
# Real hardware interface (gclib)
# --------------------------------------------------------------------------
class GalilAxis:
    def __init__(self, ip: str, axis: str):
        self.axis = axis
        self.g = gclib.py()
        self.g.GOpen(f"{ip} --direct -s ALL")
        print(f"Connected: {self.g.GInfo()}")

    def cmd(self, s: str) -> str:
        return self.g.GCommand(s).strip()

    def read_baseline(self) -> dict:
        ax = self.axis
        return {
            "KP": float(self.cmd(Cmds.QUERY_KP.format(ax=ax))),
            "KI": float(self.cmd(Cmds.QUERY_KI.format(ax=ax))),
            "KD": float(self.cmd(Cmds.QUERY_KD.format(ax=ax))),
            "TL": float(self.cmd(Cmds.QUERY_TL.format(ax=ax))),
            "ER": float(self.cmd(Cmds.QUERY_ER.format(ax=ax))),
        }

    def set_gains(self, kp: float, ki: float, kd: float):
        ax = self.axis
        self.cmd(Cmds.SET_KP.format(ax=ax, v=kp))
        self.cmd(Cmds.SET_KI.format(ax=ax, v=ki))
        self.cmd(Cmds.SET_KD.format(ax=ax, v=kd))

    def motor_on(self):
        self.cmd(Cmds.MOTOR_ON.format(ax=self.axis))

    def motor_off(self):
        self.cmd(Cmds.MOTOR_OFF.format(ax=self.axis))

    def stop(self):
        self.cmd(Cmds.STOP.format(ax=self.axis))

    def move_and_capture(self, distance: int, cfg: TuneConfig, er_limit: float):
        """Command a relative move and poll position/error until settled or timeout.
        Returns (t, pos, err) numpy arrays. Raises SafetyAbort if following
        error exceeds cfg.err_abort_margin * er_limit.
        """
        ax = self.axis
        self.cmd(Cmds.SET_PR.format(ax=ax, v=int(distance)))
        t0 = time.time()
        self.cmd(Cmds.BEGIN.format(ax=ax))

        ts, pos, err = [], [], []
        settled_since = None
        abort_thresh = cfg.err_abort_margin * er_limit if er_limit else None

        while True:
            now = time.time() - t0
            p = float(self.cmd(Cmds.QUERY_POS.format(ax=ax)))
            e = float(self.cmd(Cmds.QUERY_ERR.format(ax=ax)))
            ts.append(now)
            pos.append(p)
            err.append(e)

            if abort_thresh and abs(e) > abort_thresh:
                self.stop()
                raise SafetyAbort(
                    f"Following error {e} exceeded {abort_thresh} "
                    f"({cfg.err_abort_margin}*ER={er_limit}) during move of {distance} counts."
                )

            moving = int(float(self.cmd(Cmds.QUERY_MOVING.format(ax=ax))))
            if moving == 0:
                if abs(e) <= cfg.settle_tol_counts:
                    if settled_since is None:
                        settled_since = now
                    elif now - settled_since >= cfg.settle_hold_time:
                        break
                else:
                    settled_since = None

            if now > cfg.max_trial_time:
                break

            time.sleep(cfg.sample_dt)

        return np.array(ts), np.array(pos), np.array(err)

    def close(self):
        try:
            self.motor_off()
        except Exception:
            pass
        self.g.GClose()





# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------
def main():
    axis = 'A'
    distance = 1000

    def handle_sigint(signum, frame):
        print("\nSIGINT received -- stopping motion and restoring baseline gains.")
        try:
            axis_iface.stop()
            axis_iface.set_gains(baseline["KP"], baseline["KI"], baseline["KD"])
        except Exception:
            pass
        axis_iface.close()
        sys.exit(1)

    signal.signal(signal.SIGINT, handle_sigint)

    try:
        axis_iface = GalilAxis('172.17.17.10', axis)

        print(f"Reading baseline gains for axis {axis}...")
        baseline = axis_iface.read_baseline()
        print(f"Baseline on axis {axis}: {baseline}")
        axis_iface.motor_on()

        for distance in [1000, -1000, 1000, -1000]:
            print(f"Moving axis {axis} by {distance} counts...")
            axis_iface.cmd(Cmds.SET_PR.format(ax=axis, v=int(distance)))
            axis_iface.cmd(Cmds.BEGIN.format(ax=axis))

            while True:
                time.sleep(0.1)
                moving = int(float(axis_iface.cmd(Cmds.QUERY_MOVING.format(ax=axis))))
                if moving == 0:
                    break


        axis_iface.motor_off()


    finally:
        try:
            #axis_iface.set_gains(baseline["KP"], baseline["KI"], baseline["KD"])
            pass
        except Exception as e:
            print(f"Error occurred: {e}")
        axis_iface.close()    


if __name__ == "__main__":
    main()        