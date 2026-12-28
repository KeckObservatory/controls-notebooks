#!/usr/bin/env python3
"""
galil_pid_tuner.py

Closed-loop PID auto-tuner for a Galil DMC-4143 (or any DMC-41x3 family
controller) over Ethernet, using Galil's `gclib` Python bindings.

WHAT THIS DOES
---------------
For each move size you specify (e.g. small/medium/large moves representative
of your actuator's real operating range), this script runs a Nelder-Mead
search over (KP, KI, KD), commanding real point-to-point moves and scoring
the captured encoder trajectory with an ITAE + overshoot + settling-time
cost function. It reports the best gain set found per move-size bucket.

Galil controllers do NOT gain-schedule automatically -- there is one active
KP/KI/KD per axis at a time. The output of this tool is a *lookup table* of
recommended gains per move-size class. If your application needs different
gains for different move sizes, your motion sequencer must write the
appropriate KP/KI/KD immediately before issuing that class of move.

SAFETY -- READ BEFORE RUNNING ON REAL HARDWARE
------------------------------------------------
1. This script only ever writes KP/KI/KD. It reads (and never modifies)
   your existing TL (torque limit) and ER (error limit) safety settings,
   and will abort a trial (stop motion, restore baseline gains) if the
   following error approaches your configured ER.
2. Verify every raw command string in `Cmds` below against your DMC-41x3
   Command Reference before running against real hardware. Command syntax
   here reflects standard Galil conversational-command conventions (KP/KI/KD,
   PR/BG, the `_XX` real-time query operands, etc.) but was not tested
   against your specific firmware revision or axis configuration.
3. Run with --simulate first. It swaps in a synthetic second-order plant so
   you can validate the optimizer, cost function, and CLI end-to-end with
   zero hardware risk before pointing it at the controller.
4. Start with --gain-bound-mult small (e.g. 1.5) so the search can't wander
   far from your current working gains, and widen it only once you trust
   the setup. Keep a hand near your amplifier E-stop for the first hardware
   run.
5. Ctrl-C at any time triggers the safety handler: motion is stopped and
   baseline gains are restored before exit.

PREREQUISITES
--------------
- Galil `gclib` installed (driver + Python bindings): pip install gclib
  (requires Galil's gclib runtime installed on this machine; see
  https://www.galil.com/downloads/gclib)
- pip install numpy scipy

USAGE
-----
  # Safe dry run against a simulated plant, no hardware needed:
  python galil_pid_tuner.py --simulate --axis A --move-sizes 1000,10000,100000

  # Real hardware, conservative first pass:
  python galil_pid_tuner.py --ip 192.168.1.100 --axis A \\
      --move-sizes 1000,10000,100000 --gain-bound-mult 1.5 --maxiter 25

Output: a JSON + CSV table of recommended gains per move size, and the raw
trial log, written to --outdir (default ./tuning_results).
"""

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
        import gclib  # imported here so --simulate doesn't require gclib installed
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
# Simulated plant, for --simulate dry runs (no hardware required)
# --------------------------------------------------------------------------
def _trapezoidal_ref(t: float, distance: float, vmax: float, amax: float) -> float:
    """Position along a trapezoidal (or triangular, if too short to reach vmax)
    velocity profile from 0 to `distance`, evaluated at time t. This mirrors
    what Galil's internal trajectory generator does for a profiled PR/BG move
    -- the quantity a real TE (following error) lags is this ramped reference,
    not the raw final target. Modeling it this way is what keeps simulated
    following error bounded (as it is on real hardware) instead of jumping to
    the full move distance at t=0.
    """
    d = abs(distance)
    sign = 1.0 if distance >= 0 else -1.0
    if d == 0:
        return 0.0
    t_acc = vmax / amax
    d_acc = 0.5 * amax * t_acc ** 2
    if 2 * d_acc >= d:
        t_acc = math.sqrt(d / amax)
        vpeak = amax * t_acc
        d_acc = 0.5 * amax * t_acc ** 2
        t_flat = 0.0
    else:
        vpeak = vmax
        t_flat = (d - 2 * d_acc) / vmax
    total = 2 * t_acc + t_flat

    if t <= 0:
        r = 0.0
    elif t <= t_acc:
        r = 0.5 * amax * t ** 2
    elif t <= t_acc + t_flat:
        r = d_acc + vpeak * (t - t_acc)
    elif t <= total:
        tt = total - t
        r = d - 0.5 * amax * tt ** 2
    else:
        r = d
    return sign * r


class SimulatedAxis:
    """A crude discrete-time PID + second-order mass-damper plant driven by a
    trapezoidal position reference, just faithful enough to exercise the
    optimizer/cost function/CLI end-to-end. Not a substitute for testing
    against the real actuator dynamics.
    """

    def __init__(self, axis: str, mass=1.0, damping=4.0, noise_counts=0.5, dt=0.002,
                 vmax=8000.0, amax=40000.0):
        self.axis = axis
        self.mass = mass
        self.damping = damping
        self.noise = noise_counts
        self.dt = dt
        self.vmax = vmax
        self.amax = amax
        self.kp = self.ki = self.kd = 0.0
        self.baseline = {"KP": 6.0, "KI": 0.02, "KD": 40.0, "TL": 9.9, "ER": 5000.0}

    def read_baseline(self):
        return dict(self.baseline)

    def set_gains(self, kp, ki, kd):
        self.kp, self.ki, self.kd = kp, ki, kd

    def motor_on(self):
        pass

    def motor_off(self):
        pass

    def stop(self):
        pass

    def move_and_capture(self, distance, cfg: TuneConfig, er_limit: float):
        target = float(distance)
        pos = 0.0
        vel = 0.0
        integ = 0.0
        prev_err = 0.0
        ts, poss, errs = [], [], []
        t = 0.0
        settled_since = None
        max_steps = int(cfg.max_trial_time / self.dt)

        # crude scale so default baseline gains behave reasonably
        kp_scale, ki_scale, kd_scale = 1.5, 0.05, 0.08

        for _ in range(max_steps):
            ref = _trapezoidal_ref(t, target, self.vmax, self.amax)
            err = ref - pos  # following error against the *profiled* reference, like real TE
            integ += err * self.dt
            deriv = (err - prev_err) / self.dt
            prev_err = err

            force = (self.kp * kp_scale * err
                     + self.ki * ki_scale * integ
                     + self.kd * kd_scale * deriv)
            accel = (force - self.damping * vel) / self.mass
            vel += accel * self.dt
            pos += vel * self.dt + np.random.randn() * self.noise * 0.01

            ts.append(t)
            poss.append(pos)
            errs.append(err)

            final_err = target - pos
            if abs(err) > cfg.err_abort_margin * er_limit:
                raise SafetyAbort(f"[sim] following error {err} exceeded abort threshold")

            if abs(final_err) <= cfg.settle_tol_counts:
                if settled_since is None:
                    settled_since = t
                elif t - settled_since >= cfg.settle_hold_time:
                    break
            else:
                settled_since = None

            t += self.dt

        return np.array(ts), np.array(poss), np.array(errs)

    def close(self):
        pass


# --------------------------------------------------------------------------
# Cost function
# --------------------------------------------------------------------------
def trajectory_cost(t: np.ndarray, pos: np.ndarray, err: np.ndarray, target: float,
                     cfg: TuneConfig) -> Tuple[float, dict]:
    """`err` is the following error captured through the move (TE against
    Galil's internal profile generator -- nonzero during normal ramping, not
    just during misbehavior). `pos` is actual measured position, used
    independently to judge overshoot/settling against the final commanded
    target. Deriving pos from err would be wrong here since err's reference
    is a moving setpoint, not the final target, for most of the move.
    """
    if len(t) < 2:
        return 1e9, {"itae": 1e9, "overshoot_pct": 100.0, "settle_time": cfg.max_trial_time}

    dt = np.diff(t, prepend=t[0])
    itae = float(np.sum(np.abs(err) * t * dt))

    overshoot = 0.0
    if target != 0:
        if target > 0:
            over = np.maximum(pos - target, 0)
        else:
            over = np.maximum(target - pos, 0)
        overshoot = float(np.max(over)) if len(over) else 0.0
    overshoot_pct = 100.0 * overshoot / abs(target) if target else 0.0

    final_err = target - pos
    settle_time = float(t[-1])
    tol = cfg.settle_tol_counts
    within = np.abs(final_err) <= tol
    for i in range(len(t)):
        if within[i:].all():
            settle_time = float(t[i])
            break

    # Weighted scalar cost: ITAE dominates, overshoot and slow settling penalized.
    cost = itae + 50.0 * overshoot_pct + 200.0 * settle_time
    return cost, {"itae": itae, "overshoot_pct": overshoot_pct, "settle_time": settle_time}


# --------------------------------------------------------------------------
# Tuning loop for one move size
# --------------------------------------------------------------------------
def tune_move_size(axis_iface, distance: int, baseline: dict, cfg: TuneConfig, log: list) -> dict:
    lo = np.array([baseline["KP"], baseline["KI"], baseline["KD"]]) / cfg.gain_bound_mult
    hi = np.array([baseline["KP"], baseline["KI"], baseline["KD"]]) * cfg.gain_bound_mult
    lo = np.maximum(lo, 0.0)
    x0 = np.array([baseline["KP"], baseline["KI"], baseline["KD"]])

    er_limit = baseline["ER"]
    eval_count = [0]

    def objective(x):
        eval_count[0] += 1
        kp, ki, kd = np.clip(x, lo, hi)
        axis_iface.set_gains(kp, ki, kd)
        try:
            directions = [distance, -distance] if cfg.both_directions else [distance]
            costs = []
            diag_last = {}
            for d in directions:
                t, pos, err = axis_iface.move_and_capture(d, cfg, er_limit)
                c, diag = trajectory_cost(t, pos, err, float(d), cfg)
                costs.append(c)
                diag_last = diag
                time.sleep(cfg.rest_time)
            total_cost = float(np.mean(costs))
        except SafetyAbort as e:
            print(f"    [ABORT] trial kp={kp:.3f} ki={ki:.4f} kd={kd:.3f}: {e}")
            axis_iface.set_gains(baseline["KP"], baseline["KI"], baseline["KD"])
            time.sleep(cfg.rest_time)
            return 1e8

        log.append({
            "move_size": distance, "kp": kp, "ki": ki, "kd": kd,
            "cost": total_cost, **diag_last,
        })
        print(f"    trial {eval_count[0]:3d}: kp={kp:.3f} ki={ki:.4f} kd={kd:.3f} "
              f"-> cost={total_cost:.1f} (itae={diag_last.get('itae',0):.1f}, "
              f"overshoot={diag_last.get('overshoot_pct',0):.1f}%, "
              f"settle={diag_last.get('settle_time',0):.3f}s)")
        return total_cost

    print(f"  Tuning move size {distance} counts "
          f"(bounds: KP[{lo[0]:.2f},{hi[0]:.2f}] KI[{lo[1]:.4f},{hi[1]:.4f}] KD[{lo[2]:.2f},{hi[2]:.2f}])")

    result = minimize(
        objective, x0, method="Nelder-Mead",
        options={"maxiter": cfg.maxiter, "xatol": 1e-3, "fatol": 1e-2, "adaptive": True},
    )

    best_kp, best_ki, best_kd = np.clip(result.x, lo, hi)
    axis_iface.set_gains(baseline["KP"], baseline["KI"], baseline["KD"])  # restore baseline
    return {"move_size": distance, "KP": float(best_kp), "KI": float(best_ki),
            "KD": float(best_kd), "cost": float(result.fun), "evals": eval_count[0]}


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------
def main():
    p = argparse.ArgumentParser(description="Closed-loop PID auto-tuner for Galil DMC-4143")
    p.add_argument("--ip", help="Controller IP address (required unless --simulate)")
    p.add_argument("--axis", default="A")
    p.add_argument("--move-sizes", default="1000,10000,100000",
                    help="Comma-separated list of move sizes in encoder counts")
    p.add_argument("--gain-bound-mult", type=float, default=2.0,
                    help="Search bounds as a multiple of baseline gains (both directions)")
    p.add_argument("--maxiter", type=int, default=30)
    p.add_argument("--settle-tol", type=float, default=5.0, help="Settling tolerance, counts")
    p.add_argument("--max-trial-time", type=float, default=8.0, help="Per-trial timeout, seconds")
    p.add_argument("--outdir", default="tuning_results")
    p.add_argument("--simulate", action="store_true", help="Use synthetic plant, no hardware needed")
    args = p.parse_args()

    if not args.simulate and not args.ip:
        p.error("--ip is required unless --simulate is set")

    move_sizes = [int(x) for x in args.move_sizes.split(",")]
    cfg = TuneConfig(
        axis=args.axis, move_sizes=move_sizes, gain_bound_mult=args.gain_bound_mult,
        maxiter=args.maxiter, settle_tol_counts=args.settle_tol,
        max_trial_time=args.max_trial_time, outdir=args.outdir,
    )
    os.makedirs(cfg.outdir, exist_ok=True)

    axis_iface = SimulatedAxis(cfg.axis) if args.simulate else GalilAxis(args.ip, cfg.axis)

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
        baseline = axis_iface.read_baseline()
        print(f"Baseline on axis {cfg.axis}: {baseline}")
        if not args.simulate:
            axis_iface.motor_on()

        all_log = []
        results = []
        for size in cfg.move_sizes:
            res = tune_move_size(axis_iface, size, baseline, cfg, all_log)
            results.append(res)
            print(f"  -> best for {size} counts: KP={res['KP']:.3f} KI={res['KI']:.4f} "
                  f"KD={res['KD']:.3f} (cost={res['cost']:.1f}, {res['evals']} evals)")

        json_path = os.path.join(cfg.outdir, "recommended_gains.json")
        with open(json_path, "w") as f:
            json.dump({"axis": cfg.axis, "baseline": baseline, "results": results}, f, indent=2)

        csv_path = os.path.join(cfg.outdir, "recommended_gains.csv")
        with open(csv_path, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=["move_size", "KP", "KI", "KD", "cost", "evals"])
            w.writeheader()
            for r in results:
                w.writerow(r)

        log_path = os.path.join(cfg.outdir, "trial_log.csv")
        if all_log:
            with open(log_path, "w", newline="") as f:
                w = csv.DictWriter(f, fieldnames=list(all_log[0].keys()))
                w.writeheader()
                w.writerows(all_log)

        print(f"\nDone. Recommended gains: {json_path} / {csv_path}")
        print(f"Full trial log: {log_path}")
        print("\nRecommended gain table:")
        print(f"{'move_size':>12} {'KP':>10} {'KI':>10} {'KD':>10}")
        for r in results:
            print(f"{r['move_size']:>12} {r['KP']:>10.3f} {r['KI']:>10.4f} {r['KD']:>10.3f}")

    finally:
        try:
            axis_iface.set_gains(baseline["KP"], baseline["KI"], baseline["KD"])
        except Exception:
            pass
        axis_iface.close()


if __name__ == "__main__":
    main()
