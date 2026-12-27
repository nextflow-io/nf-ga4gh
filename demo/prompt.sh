# The look of Oh My Zsh's robbyrussell theme for BusyBox's sh: an arrow, red
# after a command that failed, and the folder (sh's \W is empty for /). The last
# part, which doesn't show, marks the prompt's end (OSC 133;B), which the page
# looks for. This replaces the distro's own kw-prompt.sh, ENV included.
PS1='\[\033[1;3$(($? ? 1 : 2))m\]➜ \[\033[1;36m\]\W${PWD#"${PWD%/}"}\[\033[0m\] \[\033]133;B\007\]'
export PS1 ENV=/usr/lib/kw/shrc

# cat with colours, by bat, for files shown in a terminal. With options, in a
# pipe or for a file it can't read, it is the usual cat.
cat() {
  if [ -t 1 ] && [ $# -gt 0 ]; then
    for _file; do [ -f "$_file" ] && [ -r "$_file" ] || { command cat "$@"; return; }; done
    bat -- "$@"
  else command cat "$@"; fi
}
