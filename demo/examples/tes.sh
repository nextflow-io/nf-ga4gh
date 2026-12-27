# TES without Nextflow: create a task, wait for it, and read what it printed.
# This is what nf-ga4gh does for each task of a workflow.
tes=http://localhost:8000/v1/tasks

id=$(curl -s $tes -d '{
  "name": "by hand",
  "executors": [{ "image": "none", "command": ["echo", "hello from a TES task, sent with curl"] }]
}' | jq -r .id)
echo "created task $id"

for i in $(seq 1 60); do
  state=$(curl -s $tes/$id | jq -r .state)
  echo "$state"
  case $state in COMPLETE|*ERROR|CANCELED) break ;; esac
  sleep 0.5
done

curl -s "$tes/$id?view=FULL" | jq -r '.logs[0].logs[0].stdout'
