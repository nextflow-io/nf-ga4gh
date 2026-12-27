// A task that fails the first time, on purpose: Nextflow sends it to Funnel
// again as a new TES task, and asks for twice the memory.
process FLAKY {
  errorStrategy 'retry'
  maxRetries 2
  memory { 64.MB * task.attempt }
  output: stdout
  script:
  """
  if [ ${task.attempt} -lt 2 ]; then echo "not enough memory, pretend" >&2; exit 137; fi
  echo "worked on attempt ${task.attempt}, with ${task.memory}"
  """
}

workflow { FLAKY().map { it.trim() }.view() }
