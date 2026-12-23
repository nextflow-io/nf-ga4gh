// The demo's first workflow: two tasks, each run as a TES task by Funnel.
process SAY {
  input: val x
  output: stdout
  script: "echo hello ${x} from a TES task in unkernel"
}

// trim: each task's output ends in a newline, and view() adds its own
workflow { SAY(Channel.of('wasm', 'linux')).map { it.trim() }.view() }
