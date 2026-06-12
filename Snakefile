import sys

configfile: "config.yaml"

MARKERS_DIR = "results/markers"

rule all:
    input:
        "results/report.csv"

rule collect_taxonomy:
    output:
        touch(f"{MARKERS_DIR}/taxonomy.done")
    shell:
        "python -m birdpipeline.taxonomy"

rule upload_audio:
    input:
        f"{MARKERS_DIR}/taxonomy.done"
    output:
        touch(f"{MARKERS_DIR}/audio.done")
    shell:
        "python -m birdpipeline.audio_upload"

rule classify_audio:
    input:
        f"{MARKERS_DIR}/audio.done"
    output:
        touch(f"{MARKERS_DIR}/classify.done")
    shell:
        "python -m birdpipeline.classify"

rule consume_observations:
    input:
        f"{MARKERS_DIR}/taxonomy.done"
    output:
        touch(f"{MARKERS_DIR}/observations.done")
    shell:
        "python -m birdpipeline.kafka_consume"

rule generate_report:
    input:
        f"{MARKERS_DIR}/classify.done",
        f"{MARKERS_DIR}/observations.done"
    output:
        "results/report.csv"
    params:
        python = sys.executable,
        species_query = config.get("species_query", "")
    run:
        import subprocess
        cmd = [params.python, "-m", "birdpipeline.report"]
        if params.species_query:
            cmd += ["--species-query", params.species_query]
        subprocess.run(cmd, check=True)