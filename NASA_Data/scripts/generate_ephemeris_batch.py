"""Generate the reviewed historical event batch using the existing JPL client."""
import json, math, sys
from pathlib import Path
from datetime import timedelta
import generate_ephemeris_parker_solar_probe as h

ROOT=Path(__file__).resolve().parents[2]
BASE=ROOT/"NASA_Data/events_in_our_solar_system"
FRAME={"center":h.CENTER,"ref_system":h.REF_SYSTEM,"ref_plane":h.REF_PLANE,
       "out_units":h.OUT_UNITS,"time_type":h.TIME_TYPE,"vec_table":h.VEC_TABLE}
SOURCE={"name":"JPL Horizons","service":h.HORIZONS_URL}
def date(s): return h.parse_utcish(s+" 00:00:00")
def query(target,start,end,step):
    t,pv,sig=h.horizons_vectors_chunked(target,h.fmt_utcish(start),h.fmt_utcish(end),step)
    if len(t)<2 or len(pv)!=6*len(t) or not all(math.isfinite(x) for x in t+pv):
        raise ValueError(f"Invalid vectors: {target}")
    if any(b<=a or b-a>h.step_seconds(step)/86400+1e-6 for a,b in zip(t,t[1:])):
        raise ValueError(f"Noncontinuous vector grid: {target}")
    return t,pv,sig
def meta(sig): return {"source":SOURCE,"frame":FRAME,"signature":sig}
def main():
    specs=json.loads((BASE/"pending/mission-batch.json").read_text())["events"]
    catalogue=json.loads((BASE/"catalog.json").read_text())
    enabled={e["id"] for e in catalogue["events"] if e.get("enabled")}
    specs=[s for s in specs if s["id"] not in enabled]
    if not specs:
        print("All batch events already published");return
    start=min(date(s["start"]) for s in specs)
    end=max(date(s["end"]) for s in specs)
    end=start+timedelta(days=((end-start).days+4)//5*5)
    # Retrieve one planetary grid for the batch, then slice per event.
    ref=None; bodies={}; signature={}
    for name,target in h.MAJOR_BODIES:
        t,pv,sig=query(target,start,end,"5 d")
        if ref is None:ref=t;signature=sig
        elif len(t)!=len(ref) or any(abs(a-b)>1e-8 for a,b in zip(t,ref)):
            raise ValueError("Major-body epoch mismatch: "+name)
        bodies[str(target)]={"name":name,"pv":pv}
    failures=[]
    for spec in specs:
        id=spec["id"]
        try:
            t,pv,sig=query(spec["target"],date(spec["start"]),date(spec["end"]),"1 d")
            # Refuse to silently truncate the specified historical track.
            if t[-1]-t[0] < (date(spec["end"])-date(spec["start"])).days-2:
                raise ValueError("Primary trajectory coverage truncated")
            first=max(i for i,jd in enumerate(ref) if jd<=t[0]+1e-9)
            last=next(i for i,jd in enumerate(ref) if jd>=t[-1]-1e-9)
            root=BASE/"output"/id
            data={"ephemeris/planets_5d.json":{"schema":"mcs-ephem-multi-v1",
                    "t_jd":ref[first:last+1],"objects":{k:{"name":v["name"],"pv":v["pv"][first*6:(last+1)*6]} for k,v in bodies.items()},"meta":meta(signature)}}
            datasets=[{"id":"planets_5d","file":"ephemeris/planets_5d.json"}]
            def add(name,t,pv,sig):
                fn=f"ephemeris/{name}.json"
                data[fn]={"schema":"mcs-ephem-v1","t_jd":t,"pv":pv,
                          "meta":{**meta(sig),"object":{"name":spec["title"],"command":spec["target"]}}}
                datasets.append({"id":name,"file":fn})
            add(spec["probeDatasetId"],t,pv,sig)
            for w in spec["windows"]:
                a,b,c=query(spec["target"],date(w["start"]),date(w["end"]),"10 m")
                if a[0]<t[0] or a[-1]>t[-1]:raise ValueError("Encounter window outside primary coverage")
                add(w["id"],a,b,c)
            for fn,obj in data.items():h.write_json(root/fn,obj)
            h.write_json(root/"manifest.json",{"schema":"mcs-ephem-manifest-v1",
                "source":SOURCE,"frame":FRAME,"datasets":datasets})
            print(f"READY {id}: {len(t)} primary samples",flush=True)
        except Exception as exc:
            failures.append(id);print(f"SKIPPED {id}: {exc}",file=sys.stderr,flush=True)
    print("Source failures:",",".join(failures) or "none",flush=True)

if __name__=="__main__":main()
