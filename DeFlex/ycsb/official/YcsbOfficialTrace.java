// YcsbOfficialTrace — the request stream of the OFFICIAL YCSB CoreWorkload
// (github.com/brianfrankcooper/YCSB, site.ycsb.generator.*), written in the
// trace format of YcsbGen.h so that ycsb_deflex, Snoopy and OasisDB all replay it.
//
// Mirrors CoreWorkload.doTransaction for readproportion/updateproportion
// (no scan / insert / rmw):
//   op      DiscreteGenerator {READ: readprop, UPDATE: 1-readprop}
//   key     requestdistribution=uniform : UniformLongGenerator(0, records-1)
//           requestdistribution=zipfian : ScrambledZipfianGenerator(0, records)  (CoreWorkload
//             passes insertstart+insertcount+expectednewkeys; with no inserts that is
//             records, and nextKeynum() rejects keynum > records-1)
//             = ZipfianGenerator over ITEM_COUNT=1e10 items, then fnvhash64 % itemcount.
//             theta = 0.99 uses YCSB's precomputed ZETAN; any other theta computes
//             zeta(1e10, theta) once (parallel; YCSB itself only supports 0.99).
// The key written is YCSB's keynum (YCSB names it "user"+fnvhash64(keynum)).
// YCSB draws from ThreadLocalRandom (no seed): generate ONE trace per workload
// and replay that file in every system.
//
//   java -cp ycsb-gen.jar YcsbOfficialTrace <records> <ops> <readprop> uniform|zipfian <theta> <out.trc> [insertprop]
//
// (11/05/26) insertprop > 0 (growing database): CoreWorkload with insertproportion.
//   op      DiscreteGenerator {READ: readprop, UPDATE: updateprop, INSERT: insertprop}, where
//           readprop + updateprop + insertprop = 1 and updateprop = 1 - readprop - insertprop
//   INSERT  key = transactioninsertkeysequence.nextValue() (CounterGenerator from <records>,
//           every insert acknowledged at once: one client thread)
//   READ/UPDATE key: CoreWorkload.nextKeynum() with expectednewkeys = ops * insertprop * 2:
//           zipfian -> ScrambledZipfianGenerator(0, records + expectednewkeys), uniform ->
//           UniformLongGenerator(0, records - 1) (CoreWorkload's uniform chooser covers the
//           initial records only), rejecting keys beyond the last inserted one.
//   Format "YCSBTRC2": as TRC1 plus f64 insertprop after read_prop; op 2 = INSERT.
import site.ycsb.Utils;
import site.ycsb.generator.*;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.stream.LongStream;

public class YcsbOfficialTrace {
  static double zeta(long n, double theta) {
    final int chunks = 4096;
    return LongStream.range(0, chunks).parallel().mapToDouble(c -> {
      long lo = n * c / chunks, hi = n * (c + 1) / chunks;
      double s = 0;
      for (long i = hi; i > lo; --i) s += 1.0 / Math.pow(i, theta);   // terms (lo, hi], small first
      return s;
    }).sum();
  }

  public static void main(String[] a) throws Exception {
    if (a.length != 6 && a.length != 7) {
      System.err.println("usage: YcsbOfficialTrace <records> <ops> <readprop> uniform|zipfian <theta> <out.trc> [insertprop]");
      System.exit(2);
    }
    final long records = Long.parseLong(a[0]), ops = Long.parseLong(a[1]);
    final double readprop = Double.parseDouble(a[2]);
    final boolean zipf = a[3].equals("zipfian");
    final double theta = zipf ? Double.parseDouble(a[4]) : 0.0;
    final double insertprop = a.length == 7 ? Double.parseDouble(a[6]) : 0.0;
    final double updateprop = 1 - readprop - insertprop;
    if (insertprop < 0 || updateprop < -1e-12) { System.err.println("readprop + insertprop must be <= 1"); System.exit(2); }

    DiscreteGenerator opgen = new DiscreteGenerator();
    if (readprop > 0) opgen.addValue(readprop, "READ");
    if (updateprop > 1e-12) opgen.addValue(updateprop, "UPDATE");
    if (insertprop > 0) opgen.addValue(insertprop, "INSERT");
    final long expectednewkeys = (long) (ops * insertprop * 2.0);
    CounterGenerator insertseq = new CounterGenerator(records);
    long lastInserted = records - 1;

    NumberGenerator keygen;
    long itemcount = records + expectednewkeys + 1;
    ZipfianGenerator zg = null;
    if (!zipf) {
      keygen = new UniformLongGenerator(0, records - 1);
    } else if (theta == ScrambledZipfianGenerator.USED_ZIPFIAN_CONSTANT) {
      keygen = new ScrambledZipfianGenerator(0, records + expectednewkeys);   // exactly what CoreWorkload builds
    } else {
      long t0 = System.currentTimeMillis();
      double z = zeta(ScrambledZipfianGenerator.ITEM_COUNT, theta);
      System.err.printf("zeta(1e10, %.3f) = %.6f (%.1f s)%n", theta, z, (System.currentTimeMillis() - t0) / 1000.0);
      zg = new ZipfianGenerator(0, ScrambledZipfianGenerator.ITEM_COUNT, theta, z);   // ScrambledZipfian's inner generator
      keygen = null;
    }

    try (OutputStream out = new BufferedOutputStream(new FileOutputStream(a[5]), 1 << 22)) {
      ByteBuffer h = ByteBuffer.allocate(8 + 8 + 8 + 4 + 4 + 8 + 8 + 8).order(ByteOrder.LITTLE_ENDIAN);
      h.put((insertprop > 0 ? "YCSBTRC2" : "YCSBTRC1").getBytes("US-ASCII"));
      h.putLong(records).putLong(ops).putInt(160).putInt(zipf ? 1 : 0).putDouble(theta).putDouble(readprop);
      if (insertprop > 0) {   // TRC2: insertprop before the seed field
        out.write(java.util.Arrays.copyOf(h.array(), h.position()));
        ByteBuffer h2 = ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN);
        h2.putDouble(insertprop).putLong(0);
        out.write(h2.array());
      } else {
        h.putLong(0);
        out.write(h.array());
      }
      ByteBuffer r = ByteBuffer.allocate(5).order(ByteOrder.LITTLE_ENDIAN);
      for (long i = 0; i < ops; ++i) {
        String op = opgen.nextString();
        long k;
        byte t;
        if (op.equals("INSERT")) {
          k = insertseq.nextValue();
          lastInserted = k;
          t = 2;
        } else {
          do {   // CoreWorkload.nextKeynum(): reject keys beyond the last inserted one
            if (zg != null) k = Utils.fnvhash64(zg.nextValue()) % itemcount;
            else k = keygen.nextValue().longValue();
          } while (k > lastInserted);
          t = (byte) (op.equals("READ") ? 0 : 1);
        }
        if (k > 0xFFFFFFFFL) throw new IllegalStateException("key beyond u32");
        r.clear();
        r.put(t).putInt((int) k);
        out.write(r.array());
      }
    }
    System.err.println("wrote " + ops + " requests to " + a[5]);
  }
}
