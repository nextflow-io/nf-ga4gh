// Three steps in a row: make some reads, drop the short ones, and report. Each
// step's output is the next one's input.
//
// Then try `-resume --min 60`: the reads are kept, and only the last two steps
// run again.
params.reads  = 200
params.min    = 40
params.outdir = '/home/user/drs/results'

process READS {
  output: path 'reads.fq'
  script:
  """
  awk 'BEGIN { srand(1); split("A C G T", b, " "); for (i = 1; i <= ${params.reads}; i++) {
    n = 20 + int(rand() * 60); s = q = ""; for (j = 0; j < n; j++) { s = s b[1 + int(rand() * 4)]; q = q "I" }
    printf "@read%d\\n%s\\n+\\n%s\\n", i, s, q } }' > reads.fq
  """
}

process TRIM {
  input:  path reads
  output: path 'kept.fq.gz'
  script:
  """
  paste - - - - < ${reads} | awk -F'\\t' 'length(\$2) >= ${params.min}' | tr '\\t' '\\n' | gzip > kept.fq.gz
  """
}

process REPORT {
  publishDir params.outdir, mode: 'copy'
  input:  path kept
  output: path 'report.txt'
  script:
  """
  gzip -dc ${kept} | awk 'NR % 4 == 2 { n++; t += length(\$0) } END { printf "%d of ${params.reads} reads kept, %.1f bases on average\\n", n, t / n }' > report.txt
  """
}

workflow { READS | TRIM | REPORT | view { it.text.trim() } }
