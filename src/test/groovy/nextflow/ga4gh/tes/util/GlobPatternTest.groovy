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

import spock.lang.Specification

class GlobPatternTest extends Specification {

    def 'should translate globs to POSIX wildcards'() {
        expect:
        GlobPattern.toPosix(GLOB).keySet() as List == EXPECTED

        where:
        GLOB                | EXPECTED
        // file names, which Nextflow escapes when they have glob characters
        'a.txt'             | ['a.txt']
        '{a}.txt'           | ['{a}.txt']
        'a\\[1\\].txt'      | ['a[1].txt']
        'a\\*.txt'          | ['a[*].txt']
        'a\\?.txt'          | ['a[?].txt']
        // POSIX wildcards are sent as they are
        '*.txt'             | ['*.txt']
        'a?.txt'            | ['a?.txt']
        '[ab].txt'          | ['[ab].txt']
        '[!ab].txt'         | ['[!ab].txt']
        '[a-c]*.txt'        | ['[a-c]*.txt']
        '**.txt'            | ['**.txt']
        // one brace group
        '{x,y}.txt'         | ['x.txt', 'y.txt']
        '*{1,2}.fq.gz'      | ['*1.fq.gz', '*2.fq.gz']
        '{a,b}/*.txt'       | ['a/*.txt', 'b/*.txt']
        '[ab]{1,2}.txt'     | ['[ab]1.txt', '[ab]2.txt']
        '*[{,}].txt'        | ['*[{,}].txt']
        // several brace groups
        '*{a,b}{,_1}.gz'    | ['*a.gz', '*a_1.gz', '*b.gz', '*b_1.gz']
        '*{a}.{b,c}'        | ['*a.b', '*a.c']
        // overlapping alternatives: only identical ones are merged
        '*{a,a}.gz'         | ['*a.gz']
        '{a*,*b}'           | ['a*', '*b']
        // invalid in Nextflow, which reports the error when it collects the outputs
        '{a,b{c,d}}'        | ['{a,b{c,d}}']
        '*{1,2.txt'         | ['*{1,2.txt']
        // escaped characters
        '*\\{1,2\\}.txt'    | ['*{1,2}.txt']
        '*{a\\,b,c}.txt'    | ['*a,b.txt', '*c.txt']
        '*\\[1\\].txt'      | ['*[[]1].txt']
        'a\\[1\\].{b,c*}'   | ['a[1].b', 'a[[]1].c*']
        '{[a,b],c}.txt'     | ['[a,b].txt', 'c.txt']
        'a\\\\b.txt'        | ['a\\b.txt']
        '*\\\\b.txt'        | ['*[\\\\]b.txt']
    }

    def 'should tell wildcards from file names'() {
        expect:
        GlobPattern.toPosix(GLOB).values() as List == EXPECTED

        where:
        GLOB                | EXPECTED
        'a.txt'             | [false]
        'a\\[1\\].txt'      | [false]
        'a\\*.txt'          | [true]
        'a?.txt'            | [true]
        '[ab].txt'          | [true]
        '{x,y*}.txt'        | [false, true]
        'a\\[1\\].{b,c}'    | [false, false]
        'a\\\\b.txt'        | [false]
        '*\\\\b.txt'        | [true]
        '{a,b{c,d}}'        | [false]
    }

    def 'should turn file names into wildcards that only match them'() {
        expect:
        GlobPattern.toWildcard(NAME) == EXPECTED

        where:
        NAME                | EXPECTED
        'a.txt'             | 'a.tx[*t]'
        'index'             | 'inde[*x]'
        'x'                 | '[*x]'
        // only letters, digits and underscores are put in brackets
        'a-'                | '[*a]-'
        '.hidden~'          | '.hidde[*n]~'
        '\u00fc'            | '[*\u00fc]'
        // in a path, the first directory gets the brackets
        'stats/a.txt'       | 'stat[*s]/a.txt'
        'a/b/c.txt'         | '[*a]/b/c.txt'
        './stats/a.txt'     | './stat[*s]/a.txt'
        '-/a.txt'           | '-/a.tx[*t]'
        // glob characters only match themselves
        'a[1].txt'          | 'a[[]1].tx[*t]'
        'a*?.txt'           | 'a[*][?].tx[*t]'
        'a\\b.txt'          | 'a[\\\\]b.tx[*t]'
        'b[1]/a*'           | 'b[[][*1]]/a[*]'
        // no character to put in brackets
        '--'                | '--*'
    }

    def 'should turn the first directory of a wildcard path into a wildcard'() {
        expect:
        GlobPattern.toWildcardRoot(PATH) == EXPECTED

        where:
        PATH                | EXPECTED
        'chunks/*.txt'      | 'chunk[*s]/*.txt'
        'a/b/*.txt'         | '[*a]/b/*.txt'
        './chunks/*.txt'    | './chunk[*s]/*.txt'
        'a/b[12]/c.txt'     | '[*a]/b[12]/c.txt'
        // no directory, or already a wildcard
        '*.txt'             | '*.txt'
        '**.txt'            | '**.txt'
        '*_out/a.txt'       | '*_out/a.txt'
        '[ab]/c/*.txt'      | '[ab]/c/*.txt'
        // no character to put in brackets
        '-/*.txt'           | '-/*.txt'
    }
}
