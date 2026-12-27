"""Simulate exactly 5,000 dated pipeline attempts, including linked retry attempts."""
import numpy as np
import pandas as pd
from data.synthetic_generator.config import RANDOM_SEED, START_DATE, END_DATE
from data.synthetic_generator.generate_asset_metadata import RAW, write_dataset

ERRORS = {
    "SCHEMA_MISMATCH": "Source schema mismatch: expected field is missing or has incompatible type.",
    "DATA_QUALITY": "Required data quality check failed.",
    "SOURCE_UNAVAILABLE": "Source dataset could not be read.",
    "TIMEOUT": "Pipeline exceeded its configured timeout.",
}
def main():
    rng = np.random.default_rng(RANDOM_SEED + 900)
    assets = pd.read_parquet(RAW / "data_assets/data_assets.parquet")
    pipelines = sorted(assets.loc[assets.asset_type.eq("Pipeline"),"asset_id"])
    assert "orders_ingestion" in pipelines
    start = pd.Timestamp(START_DATE).normalize()
    cutoff = pd.Timestamp(END_DATE).normalize() + pd.Timedelta(days=1)
    last_start = cutoff - pd.Timedelta(hours=6)
    seconds = int((last_start - start).total_seconds())
    assert seconds > 0
    # 4,600 original attempts: 600 failed, of which 400 get a retry.
    failures = set(rng.choice(np.arange(1,4600), size=599, replace=False).tolist()) | {0}
    retries = set(rng.choice(sorted(failures - {0}),size=400,replace=False).tolist())
    demo_time = cutoff - pd.Timedelta(days=17,hours=15)
    if not start <= demo_time <= last_start:
        demo_time = start + (last_start-start)/2
    records = []
    def append(pipeline, run_id, when, status, code="", incident="", attempt=1, parent=""):
        duration = int(rng.integers(30,1201))
        records.append(dict(run_id=run_id,pipeline_id=pipeline,
            start_time=when,end_time=when+pd.Timedelta(seconds=duration),
            duration_seconds=duration,status=status,error_code=code,
            error_message=ERRORS.get(code,""),incident_id=incident,
            attempt_number=attempt,parent_run_id=parent,is_demo_incident=incident=="INC000001"))
        return records[-1]

    for i in range(4600):
        pipeline = "orders_ingestion" if i==0 else str(rng.choice(pipelines))
        when = demo_time if i==0 else start + pd.Timedelta(seconds=int(rng.integers(0,seconds)))
        failed = i in failures
        code = ("SCHEMA_MISMATCH" if i==0 else str(rng.choice(list(ERRORS)))) if failed else ""
        incident = f"INC{i+1:06d}" if failed else ""
        original = append(pipeline,f"RUN{i+1:06d}",when,"Failed" if failed else "Success",code,incident)
        if i in retries:
            retry_when = original["end_time"] + pd.Timedelta(minutes=int(rng.integers(5,121)))
            recovered = rng.random() < 0.80
            append(pipeline,f"RUNR{i+1:06d}",retry_when,"Success" if recovered else "Failed",
                   "" if recovered else code,incident,2,original["run_id"])

    df = pd.DataFrame(records).sort_values(["start_time","run_id"]).reset_index(drop=True)
    assert len(df)==5000 and df.run_id.is_unique
    assert df.pipeline_id.isin(pipelines).all()
    assert df.start_time.ge(start).all() and df.end_time.lt(cutoff).all()
    assert (df.end_time > df.start_time).all()
    assert df.loc[df.status.eq("Failed"),"error_code"].ne("").all()
    assert df.loc[df.status.eq("Success"),"error_code"].eq("").all()
    # Verify retry ancestry, incident identity and chronology.
    retry = df[df.attempt_number.eq(2)].merge(
        df[df.attempt_number.eq(1)],left_on="parent_run_id",right_on="run_id",
        suffixes=("_retry","_original"),validate="one_to_one")
    assert len(retry)==400
    assert (retry.status_original=="Failed").all()
    assert (retry.pipeline_id_retry==retry.pipeline_id_original).all()
    assert (retry.incident_id_retry==retry.incident_id_original).all()
    assert (retry.start_time_retry>=retry.end_time_original).all()
    write_dataset("pipeline_runs","pipeline_runs",df)
    print(df.status.value_counts().to_string())
    print("\nDemo incident:")
    print(df.loc[df.is_demo_incident,["run_id","pipeline_id","start_time","status","error_code"]].to_string(index=False))

if __name__ == "__main__":
    main()
