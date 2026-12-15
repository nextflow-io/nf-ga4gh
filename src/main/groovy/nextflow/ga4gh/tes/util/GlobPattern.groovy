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
     * @return The equivalent TES output paths, e.g. `*.bam` and `*.bai`
     */
    static List<String> toPosix(String glob) {
        if( !FilePatternSplitter.isMatchingPattern(glob) ) {
            final name = FilePatternSplitter.GLOB.strip(glob)
            if( !name.contains('*') && !name.contains('?') )
                return [name]
            // the file name itself looks like a wildcard
            return [glob.findAll(TOKEN).collect { String it -> unescape(it) }.join('')]
        }

        List<String> result = ['']
        List<String> group = null       // alternatives of the current brace group
        for( final token : glob.findAll(TOKEN) ) {
            if( token == '{' ) {
                if( group != null )
                    return [glob]       // not a valid glob, groups can't be nested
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
                group[-1] = group[-1] + unescape(token)
            }
            else {
                result = result.collect { String head -> head + unescape(token) }
            }
        }
        if( group != null )
            return [glob]               // not a valid glob, the group is never closed
        return result.findAll().unique()
    }

    /**
     * Not all TES servers support backslash escapes, but a bracket expression
     * works with any of them.
     */
    private static String unescape(String token) {
        if( !token.startsWith('\\') )
            return token
        final ch = token.substring(1)
        return ch in ['*', '?', '['] ? "[$ch]".toString() : ch
    }
}
