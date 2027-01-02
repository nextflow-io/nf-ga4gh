package nextflow.ga4gh

import groovy.transform.CompileStatic
import nextflow.cli.Launcher
import nextflow.cli.PluginExecAware
import nextflow.exception.AbortOperationException
import nextflow.ga4gh.trs.TrsPull
import nextflow.plugin.BasePlugin
import org.pf4j.PluginWrapper
/**
 * Nextflow plugin for GA4GH extensions
 *
 * @author Paolo Di Tommaso <paolo.ditommaso@gmail.com>
 */
@CompileStatic
class Ga4ghPlugin extends BasePlugin implements PluginExecAware {

    Ga4ghPlugin(PluginWrapper wrapper) {
        super(wrapper)
    }

    /** Runs {@code nextflow plugin nf-ga4gh:<cmd> <args>} */
    @Override
    int exec(Launcher launcher, String pluginId, String cmd, List<String> args) {
        if( cmd != 'trs-pull' )
            throw new AbortOperationException("Unknown command: $pluginId:$cmd -- ${TrsPull.USAGE}")
        TrsPull.run(args)
        return 0
    }

}
