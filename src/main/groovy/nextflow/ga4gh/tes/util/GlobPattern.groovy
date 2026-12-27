/*
 * Copyright 2013-2024, Seqera Labs
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package nextflow.ga4gh.tes.util

import java.util.regex.Pattern

import groovy.transform.CompileStatic
import nextflow.file.FilePatternSplitter

/**
 * Translates Nextflow output globs to the wildcards that TES supports.
 *
 * TES 1.1 only allows POSIX wildcards (`*`, `?` and `[ ]`) in `tesOutput.path`,
 * but Nextflow globs can also have brace groups, e.g. `*.{bam,bai}`.
 */
@CompileStatic
class GlobPattern {

    // an escaped character, a bracket expression or any other character
    private static final Pattern TOKEN = ~/(?s)\\.|\[[^\]]*\]|./

    /**
     * Translate a glob to POSIX wildcards, one for each alternative of its brace
     * groups.
     *
     * @param glob A process output path, e.g. `*.{bam,bai}`
     * @return The equivalent TES output paths, e.g. `*.bam` and `*.bai`, and
     *      whether each of them is a wildcard or a plain file name
     */
    static Map<String,Boolean> toPosix(String glob) {
        final alternatives = FilePatternSplitter.isMatchingPattern(glob) ? expandBraces(glob) : [glob]
        // not a valid glob, Nextflow reports the error when it collects the outputs
        if( alternatives == null )
            return [(glob): false]

        final Map<String,Boolean> result = new LinkedHashMap<>()
        for( final path : alternatives ) {
            final tokens = path.findAll(TOKEN)
            final name = tokens.collect { String it -> it.startsWith('\\') ? it.substring(1) : it }.join('')
            // a file name with an asterisk or question mark looks like a wildcard to a TES server
            final wildcard = name.contains('*') || name.contains('?') || tokens.any { String it -> it.length() > 1 && it.startsWith('[') }
            result.put(wildcard ? tokens.collect { String it -> unescape(it) }.join('') : name, wildcard)
        }
        return result
    }

    /**
     * @return The glob's alternatives, with escaped characters left as they are,
     *      or {@code null} if a brace group is nested or never closed
     */
    private static List<String> expandBraces(String glob) {
        List<String> result = ['']
        List<String> group = null       // alternatives of the current brace group
        for( final token : glob.findAll(TOKEN) ) {
            if( token == '{' ) {
                if( group != null )
                    return null
                group = ['']
            }
            else if( token == ',' && group != null ) {
                group << ''
            }
            else if( token == '}' && group != null ) {
                final alternatives = group
                result = result.collectMany { String head -> alternatives.collect { String it -> head + it } }
                group = null
            }
            else if( group != null ) {
                group[-1] = group[-1] + token
            }
            else {
                result = result.collect { String head -> head + token }
            }
        }
        return group == null ? result.findAll() : null
    }

    /**
     * Turn a file name into a wildcard that only matches this name.
     *
     * One character is written as a bracket expression together with `*`, e.g.
     * `inde[*x]`, because some servers only expand paths that contain an
     * asterisk. It is a letter, digit or underscore, because others are
     * not safe in brackets (`[*-]` is not valid everywhere, and `[*.]` may not
     * match the dot of a hidden file), and it is in the first directory, if any.
     *
     * @param name A file name or path, not a glob, e.g. `a[1].txt` or `stats/a.txt`
     * @return A wildcard path, e.g. `a[[]1].tx[*t]` or `stat[*s]/a.txt`. Without a
     *      character to put in brackets it ends with `*`, and may match other names
     */
    static String toWildcard(String name) {
        final matcher = name =~ /(?s)((?:[^\p{L}\p{N}_]*\/)?[^\/]*)([\p{L}\p{N}_])(.*)/
        return matcher.matches()
            ? escape(matcher.group(1)) + "[*${matcher.group(2)}]" + escape(matcher.group(3))
            : escape(name) + '*'
    }

    /**
     * Turn the first directory of a wildcard path into a wildcard that only
     * matches its name.
     *
     * @param path A wildcard path, e.g. `chunks/*.txt`
     * @return The path with a wildcard for the first directory, e.g. `chunk[*s]/*.txt`,
     *      or the same path when it has none or it is a wildcard already
     */
    static String toWildcardRoot(String path) {
        final matcher = path =~ /^(?:[^*?\[\/]+\/)+/
        final dirs = matcher.find() ? matcher.group() : ''
        return dirs =~ /[\p{L}\p{N}_]/ ? toWildcard(dirs) + path.substring(dirs.length()) : path
    }

    /**
     * Write the wildcard characters of a file name as bracket expressions, so
     * that they only match themselves.
     */
    private static String escape(String name) {
        return name.collect { String it -> unescape("\\$it") }.join('')
    }

    /**
     * Write an escaped character of a wildcard path as a bracket expression,
     * because not all TES servers support backslash escapes.
     */
    private static String unescape(String token) {
        if( !token.startsWith('\\') )
            return token
        final ch = token.substring(1)
        // a lone backslash is an escape for some servers (e.g. Go's filepath.Match)
        // and a literal for others (e.g. Python's glob), `[\\]` matches it for both
        if( ch == '\\' )
            return '[\\\\]'
        return ch in ['*', '?', '['] ? "[$ch]".toString() : ch
    }
}
