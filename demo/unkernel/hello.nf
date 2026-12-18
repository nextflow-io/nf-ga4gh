// The demo's first workflow: two tasks, each run as a TES task by Funnel.
process SAY {
  input: val x
  output: stdout
  script: "echo hello ${x} from a TES task in unkernel"
}

workflow { SAY(Channel.of('wasm', 'linux')).view() }
