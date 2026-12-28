# The TES API from Python, with py-tes: the library in Snakemake's TES
# plugin and in cwl-tes. Sends a task with an input of its own, waits for
# it, and reads what it printed.
import sys
import tes

client = tes.HTTPClient(sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8000", timeout=10)

task = tes.Task(
    name="from Python",
    inputs=[tes.Input(path="/work/dna.txt", content="GATTACA\nCCGGTTA\n", type="FILE")],
    executors=[tes.Executor(
        image="none",
        workdir="/work",
        command=["sh", "-c", "echo hello from a TES task, sent with py-tes; rev dna.txt | tr ACGT TGCA"],
    )],
)
task_id = client.create_task(task)
print("created task", task_id)

done = client.wait(task_id, timeout=60)
print(done.state)
print(client.get_task(task_id, view="FULL").logs[-1].logs[0].stdout)
