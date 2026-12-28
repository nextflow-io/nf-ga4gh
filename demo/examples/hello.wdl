version 1.2

# The same as hello.nf in another workflow language, WDL: two tasks side by
# side, which Sprocket (sprocket.bio) sends to the TES server. Its settings are
# in ~/.config/sprocket/sprocket.toml.
task say {
  input {
    String who
  }

  command <<<
    echo "hello ~{who} from a TES task, sent by Sprocket"
  >>>

  output {
    String said = read_string(stdout())
  }

  requirements {
    container: "none"
  }
}

workflow hello {
  scatter (who in ["wasm", "linux"]) {
    call say { who }
  }

  output {
    Array[String] greetings = say.said
  }
}
