package nfwarm;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/**
 * Keeps one Nextflow JVM warm for the demo's `nextflow run` commands.
 *
 * It runs the given command a few times to load and JIT-compile Nextflow,
 * Groovy and the plugin, then serves runs one at a time. The demo's snapshot
 * is taken once it is ready, so a visitor's first run starts warm. Nextflow
 * can run repeatedly in one JVM: each run sets up its own session, logger
 * and plugin manager, and stops the plugins when it ends.
 *
 * Protocol, under DIR (default /tmp/nfwarm): the client takes DIR/lock with
 * mkdir, makes a request directory D holding `args` and `env` (both
 * NUL-separated) and fifos `out` and `err`, and writes D's path as one line
 * to the fifo DIR/req. The server runs the command with D/out and D/err as
 * System.out and System.err and D/env as Nextflow's environment, writes the
 * exit status to D/rc, closes the fifos and removes DIR/lock. The JVM's
 * working directory cannot change, so the client sends only runs started in
 * the directory named in DIR/cwd. Writing  to the fifo D/ctl aborts
 * the run, as Ctrl-C would; the JVM itself ignores SIGINT, as a background
 * process started from a script does.
 */
public class Server {
    static final Path DIR = Path.of(System.getProperty("nfwarm.dir", "/tmp/nfwarm"));
    // Nextflow keeps the System.out and System.err it first sees, so they are
    // installed once, before it starts, and each run retargets them.
    static final Switch OUT = new Switch(new FileOutputStream(FileDescriptor.out));
    static final Switch ERR = new Switch(new FileOutputStream(FileDescriptor.err));

    static final class Switch extends OutputStream {
        final OutputStream home;
        volatile OutputStream to;
        Switch(OutputStream home) { this.home = this.to = home; }
        @Override public void write(int b) throws IOException { to.write(b); }
        @Override public void write(byte[] b, int off, int len) throws IOException { to.write(b, off, len); }
        @Override public void flush() throws IOException { to.flush(); }
    }

    // Each run installs INT and TERM handlers that abort its session, and they
    // stay after it ends; the server puts its own back, so TERM still stops it.
    static final Map<String, sun.misc.SignalHandler> SIGNALS = new HashMap<>();

    public static void main(String[] warmUp) throws Exception {
        for (String name : new String[] {"INT", "TERM"}) {
            try {
                sun.misc.Signal sig = new sun.misc.Signal(name);
                sun.misc.SignalHandler h = sun.misc.Signal.handle(sig, sun.misc.SignalHandler.SIG_DFL);
                sun.misc.Signal.handle(sig, h);
                SIGNALS.put(name, h);
            } catch (IllegalArgumentException ignored) { }
        }
        System.setOut(new PrintStream(OUT, true, StandardCharsets.UTF_8));
        System.setErr(new PrintStream(ERR, true, StandardCharsets.UTF_8));
        nextflow.util.LoggerHelper.bootstrapLogger();
        if (Boolean.parseBoolean(System.getProperty("nfwarm.keepPlugins", "true"))) keepPlugins();
        // the warm-up commands, separated by "--and" (run hello.nf --and run drs.nf):
        // each round runs each of them, so what each one loads is warm too
        List<String[]> commands = new ArrayList<>();
        List<String> current = new ArrayList<>();
        for (String arg : warmUp) {
            if (arg.equals("--and")) { commands.add(current.toArray(new String[0])); current.clear(); }
            else current.add(arg);
        }
        commands.add(current.toArray(new String[0]));
        int rounds = Integer.getInteger("nfwarm.rounds", 4);
        for (int i = 0; i < rounds; i++) {
            for (String[] command : commands) {
                long t = System.nanoTime();
                int rc = run(command);
                System.out.printf("[nfwarm] warm-up %d, %s: exit %d, %.1fs%n", i + 1, String.join(" ", command), rc, (System.nanoTime() - t) / 1e9);
                if (rc != 0) System.exit(1);
            }
        }
        if (Boolean.parseBoolean(System.getProperty("nfwarm.scrub", "true"))) scrubHeap();
        else System.gc();
        Files.writeString(DIR.resolve("cwd"), System.getProperty("user.dir") + "\n");
        Files.writeString(DIR.resolve("pid"), ProcessHandle.current().pid() + "\n");
        System.out.println("[nfwarm] ready");
        while (true) {
            // a fifo reaches end of file whenever its last writer closes, so open it again
            try (BufferedReader req = Files.newBufferedReader(DIR.resolve("req"))) {
                for (String line; (line = req.readLine()) != null; ) {
                    if (!line.isBlank()) serve(Path.of(line.trim()));
                }
            }
        }
    }

    // Nextflow sets up its plugin system at the start of each run and stops it at
    // the end, so each run loads the plugin's classes afresh, in a new class
    // loader, and runs them cold: about 2 s of a warm run. Keep it instead:
    // set up once, never stopped. A started plugin's start is a no-op, and
    // executors are new objects for each run.
    static void keepPlugins() throws Exception {
        nextflow.plugin.Plugins.getManager(); // initializes the class, and so INSTANCE, first
        var field = nextflow.plugin.Plugins.class.getDeclaredField("INSTANCE");
        var theUnsafe = sun.misc.Unsafe.class.getDeclaredField("theUnsafe");
        theUnsafe.setAccessible(true);
        var unsafe = (sun.misc.Unsafe) theUnsafe.get(null);
        unsafe.putObject(unsafe.staticFieldBase(field), unsafe.staticFieldOffset(field), new KeptPlugins());
    }

    static class KeptPlugins extends nextflow.plugin.PluginsFacade {
        @Override
        public synchronized void init(boolean embedded) {
            if (getManager() == null) super.init(embedded);
        }

        // The config can ask for another version than the one that is kept, as after the
        // page's version menu. Nextflow only says that it starts that one: offline, it
        // goes on with the plugin it has. So let go of the plugins, and set up afresh.
        @Override
        public void start(List<nextflow.plugin.PluginRef> specs) {
            for (var spec : specs) {
                var kept = getManager().getPlugin(spec.getId());
                if (kept != null && spec.getVersion() != null && !spec.getVersion().equals(kept.getDescriptor().getVersion())) {
                    super.stop();
                    super.init(false);
                    break;
                }
            }
            super.start(specs);
        }

        @Override
        public synchronized void stop() { }
    }

    // The snapshot keeps every page of memory the JVM has touched, dead objects
    // included, which compress badly; pages the guest kernel has back are left
    // out. So before it is taken: collect with no free space allowed, so the old
    // generation gives back the pages above its live objects (Serial GC damps a
    // shrink over several collections, hence the loop), then refill the young
    // generation with zeroed arrays.
    static void scrubHeap() throws Exception {
        var vm = java.lang.management.ManagementFactory.getPlatformMXBean(com.sun.management.HotSpotDiagnosticMXBean.class);
        String min = vm.getVMOption("MinHeapFreeRatio").getValue(), max = vm.getVMOption("MaxHeapFreeRatio").getValue();
        vm.setVMOption("MinHeapFreeRatio", "0");
        vm.setVMOption("MaxHeapFreeRatio", "0");
        for (int i = 0; i < 4; i++) System.gc();
        // The usual ratios again before the young generation is filled: the collection
        // that filling causes then grows the old generation back by fresh pages,
        // which the snapshot leaves out, and a visitor's first run starts with room.
        vm.setVMOption("MaxHeapFreeRatio", max);
        vm.setVMOption("MinHeapFreeRatio", min);
        long young = 0;
        for (var pool : java.lang.management.ManagementFactory.getMemoryPoolMXBeans()) {
            if (pool.getType() == java.lang.management.MemoryType.HEAP && !pool.getName().contains("Tenured"))
                young += pool.getUsage().getCommitted();
        }
        for (long n = 0; n < 2 * young; n += 64 * 1024) SINK = new byte[64 * 1024 - 16];
        SINK = null;
    }

    static volatile byte[] SINK;

    // `use-plugin nf-ga4gh@1.6.2`: loads that version, and prints the one that is loaded
    static int usePlugin(String plugin) {
        nextflow.plugin.Plugins.init();
        nextflow.plugin.Plugins.start(plugin);
        var loaded = nextflow.plugin.Plugins.getManager().getPlugin(plugin.split("@")[0]);
        System.out.println(loaded.getDescriptor().getVersion());
        return 0;
    }

    static int run(String[] args) {
        try {
            if (args.length == 2 && args[0].equals("use-plugin")) return usePlugin(args[1]);
            // Nextflow makes .nextflow (history, cache) once per JVM; the build's
            // tidy-up, or a visitor, may have removed it since
            Files.createDirectories(Path.of(".nextflow"));
            return new nextflow.cli.Launcher().command(args).run();
        } catch (Throwable t) {
            t.printStackTrace();
            return 1;
        } finally {
            // a run that fails early leaves its plugins started, and the next would refuse to start
            try { nextflow.plugin.Plugins.stop(); } catch (Throwable ignored) { }
            // and one that is stopped as it starts leaves its session's cache open, and
            // locked, so a -resume of it would fail; closing it again does nothing
            try { if (nextflow.Global.getSession() instanceof nextflow.Session s && s.getCache() != null) s.getCache().close(); } catch (Throwable ignored) { }
            SIGNALS.forEach((name, h) -> {
                try { sun.misc.Signal.handle(new sun.misc.Signal(name), h); } catch (IllegalArgumentException ignored) { }
            });
        }
    }

    static void control(Path fifo) {
        // read-write, so a client closing its end is not end of file: wait for "end"
        try (RandomAccessFile r = new RandomAccessFile(fifo.toFile(), "rw")) {
            for (String line; (line = r.readLine()) != null && !line.equals("end"); ) {
                if (line.equals("int") && nextflow.Global.getSession() instanceof nextflow.Session s) {
                    System.err.println("Interrupted: stopping the run");
                    s.abort();
                }
            }
        } catch (IOException ignored) { }
    }

    static List<String> split(Path file) throws IOException {
        String s = Files.readString(file, StandardCharsets.UTF_8);
        List<String> parts = new ArrayList<>(Arrays.asList(s.split("\0", -1)));
        if (!parts.isEmpty() && parts.get(parts.size() - 1).isEmpty()) parts.remove(parts.size() - 1);
        return parts;
    }

    static void serve(Path d) {
        int rc = 1;
        try (OutputStream out = new FileOutputStream(d.resolve("out").toFile());
             OutputStream err = new FileOutputStream(d.resolve("err").toFile())) {
            String[] args = split(d.resolve("args")).toArray(new String[0]);
            Map<String, String> env = new LinkedHashMap<>();
            for (String kv : split(d.resolve("env"))) {
                int i = kv.indexOf('=');
                if (i > 0) env.put(kv.substring(0, i), kv.substring(i + 1));
            }
            System.out.flush();
            System.err.flush();
            OUT.to = out;
            ERR.to = err;
            nextflow.SysEnv.push(env);
            Thread ctl = Thread.ofPlatform().daemon().start(() -> control(d.resolve("ctl")));
            try {
                rc = run(args);
            } finally {
                // opened read-write, a fifo never blocks
                try (RandomAccessFile end = new RandomAccessFile(d.resolve("ctl").toFile(), "rw")) {
                    end.write("end\n".getBytes(StandardCharsets.UTF_8));
                } catch (IOException ignored) { }
                ctl.join(2000);
                nextflow.SysEnv.pop();
                System.out.flush();
                System.err.flush();
                OUT.to = OUT.home;
                ERR.to = ERR.home;
            }
            Files.writeString(d.resolve("rc"), rc + "\n");
        } catch (Throwable t) {
            t.printStackTrace();
        } finally {
            try { Files.deleteIfExists(DIR.resolve("lock")); } catch (IOException ignored) { }
        }
    }
}
