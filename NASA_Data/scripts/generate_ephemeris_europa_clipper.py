"""Generate Europa Clipper cruise ephemerides from JPL Horizons (-159).

The initial testing interval extends beyond the December 2026 Earth flyby.
Future vectors are predictions, not observed spacecraft telemetry.
Reuse the established Horizons request and serialization helpers.
"""
from datetime import datetime, timezone, timedelta
from pathlib import Path
import math
import generate_ephemeris_parker_solar_probe as h

SPK_ID = -159
START = "2024-10-15 00:00:00"
# Daily grid and 5-day planet grid must cover the same endpoints.
MIN_END = datetime(2026, 12, 9, tzinfo=timezone.utc)
FRAME = {"center": h.CENTER, "ref_system": h.REF_SYSTEM,
         "ref_plane": h.REF_PLANE, "out_units": h.OUT_UNITS,
         "time_type": h.TIME_TYPE, "vec_table": h.VEC_TABLE}
SOURCE = {"name": "JPL Horizons", "service": h.HORIZONS_URL}

def vectors(target, start, end, step):
    t, pv, sig = h.horizons_vectors_chunked(target, start, end, step)
    if len(t) < 2 or len(pv) != 6 * len(t):
        raise ValueError(f"Invalid vectors for {target}")
    if not all(math.isfinite(x) for x in t + pv):
        raise ValueError(f"Nonfinite vectors for {target}")
    if any(b <= a for a, b in zip(t, t[1:])):
        raise ValueError(f"Unordered epochs for {target}")
    return t, pv, sig

def main():
    root = Path(__file__).resolve().parents[2] / "NASA_Data/events_in_our_solar_system/output/europa_clipper"
    start = h.parse_utcish(START)
    today = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    requested = max(MIN_END, today)
    days = (requested - start).days
    end = start + timedelta(days=((days + 4) // 5) * 5)
    stop = h.fmt_utcish(end)
    t, pv, sig = vectors(SPK_ID, START, stop, "1 d")
    def meta(signature):
        return {"generated_at": h.now_iso(), "source": SOURCE, "frame": FRAME,
                "signature": signature, "future_states": "predicted"}
    obj = {"name": "Europa Clipper", "spkid": SPK_ID}
    datasets = []
    outputs = {}
    def add_probe(id, times, states, signature):
        fn = f"ephemeris/{id}.json"
        outputs[fn] = {"schema": "mcs-ephem-v1", "t_jd": times, "pv": states,
                       "meta": {**meta(signature), "object": obj}}
        datasets.append({"id": id, "file": fn})
    add_probe("europa_clipper_1d", t, pv, sig)
    ref = None
    bodies = {}
    for name, spkid in h.MAJOR_BODIES:
        epochs, states, signature = vectors(spkid, START, stop, "5 d")
        if ref is None:
            ref = epochs
        elif len(ref) != len(epochs) or any(abs(a-b)>1e-9 for a,b in zip(ref,epochs)):
            raise ValueError(f"Planet grid mismatch: {name}")
        bodies[str(spkid)] = {"name": name, "pv": states}
    if ref[0] > t[0]+1e-9 or ref[-1] < t[-1]-1e-9:
        raise ValueError("Planet grid does not cover cruise")
    outputs["ephemeris/planets_5d.json"] = {
        "schema":"mcs-ephem-multi-v1","t_jd":ref,"objects":bodies,"meta":meta(sig)}
    datasets.insert(0, {"id":"planets_5d","file":"ephemeris/planets_5d.json"})
    for id, a, b in [
        ("europa_clipper_mars_ga_10m", "2025-02-28 00:00:00", "2025-03-03 00:00:00"),
        ("europa_clipper_earth_ga_10m", "2026-12-02 00:00:00", "2026-12-05 00:00:00"),
    ]:
        times, states, signature = vectors(SPK_ID, a, b, "10 m")
        if times[0]<t[0] or times[-1]>t[-1]:
            raise ValueError(f"Flyby window outside cruise: {id}")
        add_probe(id,times,states,signature)
    # Write only after all source requests and coverage checks pass.
    for fn, data in outputs.items():
        h.write_json(root/fn,data)
    h.write_json(root/"manifest.json",{"schema":"mcs-ephem-manifest-v1",
        "generated_at":h.now_iso(),"source":SOURCE,"frame":FRAME,"datasets":datasets})
    print(f"Europa Clipper: {len(t)} daily states, {len(ref)} major-body epochs; coverage {START} through {stop}")

if __name__ == "__main__":
    main()
