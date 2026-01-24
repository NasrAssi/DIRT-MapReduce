package com.example.steps;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.MultipleInputs;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

import com.example.utils.Constants;

/**
 * Step 3A: Join triples with pathSlot counts using Secondary Sort
 * 
 * This is a REDUCE-SIDE JOIN using the Secondary Sort technique.
 * No data is loaded into memory - completely scalable!
 * 
 * Input 1 (Triples from Step 1):
 *   path<TAB>slot<TAB>word<TAB>count
 * 
 * Input 2 (PathSlot counts from Step 2):
 *   path<TAB>slot<TAB>pathSlotCount
 * 
 * Output:
 *   path<TAB>slot<TAB>word<TAB>count<TAB>pathSlotCount
 * 
 * Secondary Sort ensures:
 *   - All records with the same (path, slot) go to the same reducer
 *   - PathSlot count record (sourceType=0) arrives BEFORE triples (sourceType=1)
 */
public class Step3A_JoinPathSlot {

    // Value type markers
    private static final String TYPE_PATHSLOT = "P";  // PathSlot count
    private static final String TYPE_TRIPLE = "T";    // Triple data

    // =====================================================================
    // COMPOSITE KEY: (path, slot, sourceType)
    // =====================================================================
    
    public static class CompositeKey implements WritableComparable<CompositeKey> {
        private String path = "";
        private String slot = "";
        private int sourceType = 0;  // 0 = pathSlot count (FIRST), 1 = triple (SECOND)

        public CompositeKey() {}

        public CompositeKey(String path, String slot, int sourceType) {
            this.path = path;
            this.slot = slot;
            this.sourceType = sourceType;
        }

        public void set(String path, String slot, int sourceType) {
            this.path = (path != null) ? path : "";
            this.slot = (slot != null) ? slot : "";
            this.sourceType = sourceType;
        }

        public String getPath() { return path; }
        public String getSlot() { return slot; }
        public int getSourceType() { return sourceType; }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(path);
            out.writeUTF(slot);
            out.writeInt(sourceType);
        }

        @Override
        public void readFields(DataInput in) throws IOException {
            path = in.readUTF();
            slot = in.readUTF();
            sourceType = in.readInt();
        }

        @Override
        public int compareTo(CompositeKey other) {
            int cmp = this.path.compareTo(other.path);
            if (cmp != 0) return cmp;

            cmp = this.slot.compareTo(other.slot);
            if (cmp != 0) return cmp;

            // sourceType: 0 comes before 1 (pathSlot before triples)
            return Integer.compare(this.sourceType, other.sourceType);
        }

        @Override
        public int hashCode() {
            // Hash only on natural key (path, slot) for partitioning
            return (path + Constants.TAB + slot).hashCode();
        }

        @Override
        public boolean equals(Object obj) {
            if (obj instanceof CompositeKey) {
                CompositeKey other = (CompositeKey) obj;
                return path.equals(other.path) &&
                       slot.equals(other.slot) &&
                       sourceType == other.sourceType;
            }
            return false;
        }

        @Override
        public String toString() {
            return path + Constants.TAB + slot + Constants.TAB + sourceType;
        }
    }

    // =====================================================================
    // PARTITIONER: Partition by (path, slot) only
    // =====================================================================
    
    public static class JoinPartitioner extends Partitioner<CompositeKey, Text> {
        @Override
        public int getPartition(CompositeKey key, Text value, int numPartitions) {
            // Hash only on natural key (path, slot), not sourceType
            int hash = (key.getPath() + Constants.TAB + key.getSlot()).hashCode();
            return (hash & Integer.MAX_VALUE) % numPartitions;
        }
    }

    // =====================================================================
    // SORT COMPARATOR: Sort by full key (path, slot, sourceType)
    // =====================================================================
    
    public static class SortComparator extends WritableComparator {
        protected SortComparator() {
            super(CompositeKey.class, true);
        }

        @Override
        public int compare(WritableComparable a, WritableComparable b) {
            CompositeKey k1 = (CompositeKey) a;
            CompositeKey k2 = (CompositeKey) b;
            return k1.compareTo(k2);
        }
    }

    // =====================================================================
    // GROUPING COMPARATOR: Group by (path, slot) only
    // =====================================================================
    
    public static class GroupingComparator extends WritableComparator {
        protected GroupingComparator() {
            super(CompositeKey.class, true);
        }

        @Override
        public int compare(WritableComparable a, WritableComparable b) {
            CompositeKey k1 = (CompositeKey) a;
            CompositeKey k2 = (CompositeKey) b;

            int cmp = k1.getPath().compareTo(k2.getPath());
            if (cmp != 0) return cmp;

            return k1.getSlot().compareTo(k2.getSlot());
            // Ignore sourceType for grouping!
        }
    }

    // =====================================================================
    // MAPPER FOR TRIPLES (Step 1 output)
    // =====================================================================
    
    public static class TripleMapper extends Mapper<LongWritable, Text, CompositeKey, Text> {

        private CompositeKey outKey = new CompositeKey();
        private Text outValue = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString().trim();
            if (line.isEmpty()) return;

            String[] parts = line.split(Constants.TAB);
            if (parts.length < 4) {
                context.getCounter("STEP3A", "INVALID_TRIPLE").increment(1);
                return;
            }

            String path = parts[0];
            String slot = parts[1];
            String word = parts[2];
            String count = parts[3];

            // sourceType = 1 (triple - arrives SECOND)
            outKey.set(path, slot, 1);
            
            // Value format: T<TAB>word<TAB>count
            outValue.set(TYPE_TRIPLE + Constants.TAB + word + Constants.TAB + count);

            context.write(outKey, outValue);
        }
    }

    // =====================================================================
    // MAPPER FOR PATHSLOT COUNTS (Step 2 output)
    // =====================================================================
    
    public static class PathSlotMapper extends Mapper<LongWritable, Text, CompositeKey, Text> {

        private CompositeKey outKey = new CompositeKey();
        private Text outValue = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString().trim();
            if (line.isEmpty()) return;

            String[] parts = line.split(Constants.TAB);
            if (parts.length < 3) {
                context.getCounter("STEP3A", "INVALID_PATHSLOT").increment(1);
                return;
            }

            String path = parts[0];
            String slot = parts[1];
            String pathSlotCount = parts[2];

            // sourceType = 0 (pathSlot count - arrives FIRST!)
            outKey.set(path, slot, 0);
            
            // Value format: P<TAB>pathSlotCount
            outValue.set(TYPE_PATHSLOT + Constants.TAB + pathSlotCount);

            context.write(outKey, outValue);
        }
    }

    // =====================================================================
    // REDUCER: Join triples with pathSlot counts
    // =====================================================================
    
    public static class JoinReducer extends Reducer<CompositeKey, Text, Text, Text> {

        private Text outKey = new Text();
        private Text outValue = new Text();

        @Override
        protected void reduce(CompositeKey key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            String path = key.getPath();
            String slot = key.getSlot();
            long pathSlotCount = -1;

            for (Text value : values) {
                String[] parts = value.toString().split(Constants.TAB);
                if (parts.length < 2) continue;
                
                String type = parts[0];

                if (type.equals(TYPE_PATHSLOT)) {
                    // PathSlot count (arrives FIRST due to secondary sort!)
                    try {
                        pathSlotCount = Long.parseLong(parts[1]);
                        context.getCounter("STEP3A", "PATHSLOT_COUNTS").increment(1);
                    } catch (NumberFormatException e) {
                        context.getCounter("STEP3A", "INVALID_PATHSLOT_COUNT").increment(1);
                    }

                } else if (type.equals(TYPE_TRIPLE)) {
                    // Triple data
                    if (parts.length < 3) continue;
                    
                    String word = parts[1];
                    String count = parts[2];

                    if (pathSlotCount > 0) {
                        // Output: path<TAB>slot<TAB>word<TAB>count<TAB>pathSlotCount
                        outKey.set(path + Constants.TAB + slot);
                        outValue.set(word + Constants.TAB + count + Constants.TAB + pathSlotCount);
                        context.write(outKey, outValue);
                        context.getCounter("STEP3A", "JOINED_RECORDS").increment(1);
                    } else {
                        context.getCounter("STEP3A", "MISSING_PATHSLOT").increment(1);
                    }
                }
            }
        }
    }

    // =====================================================================
    // JOB CONFIGURATION
    // =====================================================================
    
    public static Job createJob(Configuration conf, String triplesInput,
                                 String pathSlotInput, String output) throws Exception {

        Job job = Job.getInstance(conf, "DIRT Step 3A - Join PathSlot (Secondary Sort)");

        job.setJarByClass(Step3A_JoinPathSlot.class);

        // Multiple inputs with different mappers
        MultipleInputs.addInputPath(job, new Path(triplesInput),
                                    TextInputFormat.class, TripleMapper.class);
        MultipleInputs.addInputPath(job, new Path(pathSlotInput),
                                    TextInputFormat.class, PathSlotMapper.class);

        job.setReducerClass(JoinReducer.class);

        // Composite key configuration
        job.setMapOutputKeyClass(CompositeKey.class);
        job.setMapOutputValueClass(Text.class);

        // Secondary sort configuration
        job.setPartitionerClass(JoinPartitioner.class);
        job.setSortComparatorClass(SortComparator.class);
        job.setGroupingComparatorClass(GroupingComparator.class);

        // Output configuration
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setOutputFormatClass(TextOutputFormat.class);

        FileOutputFormat.setOutputPath(job, new Path(output));

        return job;
    }
}
