# The look of Oh My Zsh's robbyrussell theme for BusyBox's sh: an arrow, red
# after a command that failed, and the folder (sh's \W is empty for /). The last
# part, which doesn't show, marks the prompt's end (OSC 133;B), which the page
# looks for. This replaces the distro's own kw-prompt.sh, ENV included.
PS1='\[\033[1;3$(($? ? 1 : 2))m\]➜  \[\033[1;36m\]\W${PWD#"${PWD%/}"}\[\033[0m\] \[\033]133;B\007\]'
export PS1 ENV=/usr/lib/kw/shrc
