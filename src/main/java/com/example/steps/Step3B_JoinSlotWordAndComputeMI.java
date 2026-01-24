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
 * Step 3B: Join Step3A output with slotWord counts + Compute MI using Secondary Sort
 * 
 * Input 1 (from Step 3A):
 *   path<TAB>slot<TAB>word<TAB>count<TAB>pathSlotCount
 * 
 * Input 2 (from Step 2):
 *   slot<TAB>word<TAB>slotWordCount
 * 
 * Configuration:
 *   totalCount (|*, *, *|) passed via Configuration
 * 
 * Output:
 *   path<TAB>slot<TAB>word<TAB>MI
 * 
 * MI Formula:
 *   mi(p, slot, w) = log2( (|p,slot,w| × |*,*,*|) / (|p,slot,*| × |*,slot,w|) )
 * 
 * Secondary Sort ensures:
 *   - All records with same (slot, word) go to same reducer
 *   - SlotWord count (sourceType=0) arrives BEFORE data records (sourceType=1)
 */
public class Step3B_JoinSlotWordAndComputeMI {

    // Configuration key for total count
    public static final String TOTAL_COUNT_KEY = "dirt.total.count";

    // Value type markers
    private static final String TYPE_SLOTWORD = "S";  // SlotWord count
    private static final String TYPE_DATA = "D";      // Data from Step 3A

    // =====================================================================
    // COMPOSITE KEY: (slot, word, sourceType)
    // =====================================================================
    
    public static class CompositeKey implements WritableComparable<CompositeKey> {
        private String slot = "";
        private String word = "";
        private int sourceType = 0;  // 0 = slotWord count (FIRST), 1 = data (SECOND)

        public CompositeKey() {}

        public CompositeKey(String slot, String word, int sourceType) {
            this.slot = slot;
            this.word = word;
            this.sourceType = sourceType;
        }

        public void set(String slot, String word, int sourceType) {
            this.slot = (slot != null) ? slot : "";
            this.word = (word != null) ? word : "";
            this.sourceType = sourceType;
        }

        public String getSlot() { return slot; }
        public String getWord() { return word; }
        public int getSourceType() { return sourceType; }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(slot);
            out.writeUTF(word);
            out.writeInt(sourceType);
        }

        @Override
        public void readFields(DataInput in) throws IOException {
            slot = in.readUTF();
            word = in.readUTF();
            sourceType = in.readInt();
        }

        @Override
        public int compareTo(CompositeKey other) {
            int cmp = this.slot.compareTo(other.slot);
            if (cmp != 0) return cmp;

            cmp = this.word.compareTo(other.word);
            if (cmp != 0) return cmp;

            // sourceType: 0 comes before 1
            return Integer.compare(this.sourceType, other.sourceType);
        }

        @Override
        public int hashCode() {
            return (slot + Constants.TAB + word).hashCode();
        }

        @Override
        public boolean equals(Object obj) {
            if (obj instanceof CompositeKey) {
                CompositeKey other = (CompositeKey) obj;
                return slot.equals(other.slot) &&
                       word.equals(other.word) &&
                       sourceType == other.sourceType;
            }
            return false;
        }

        @Override
        public String toString() {
            return slot + Constants.TAB + word + Constants.TAB + sourceType;
        }
    }

    // =====================================================================
    // PARTITIONER: Partition by (slot, word) only
    // =====================================================================
    
    public static class JoinPartitioner extends Partitioner<CompositeKey, Text> {
        @Override
        public int getPartition(CompositeKey key, Text value, int numPartitions) {
            int hash = (key.getSlot() + Constants.TAB + key.getWord()).hashCode();
            return (hash & Integer.MAX_VALUE) % numPartitions;
        }
    }

    // =====================================================================
    // SORT COMPARATOR: Sort by full key
    // =====================================================================
    
    public static class SortComparator extends WritableComparator {
        protected SortComparator() {
            super(CompositeKey.class, true);
        }

        @Override
        public int compare(WritableComparable a, WritableComparable b) {
            return ((CompositeKey) a).compareTo((CompositeKey) b);
        }
    }

    // =====================================================================
    // GROUPING COMPARATOR: Group by (slot, word) only
    // =====================================================================
    
    public static class GroupingComparator extends WritableComparator {
        protected GroupingComparator() {
            super(CompositeKey.class, true);
        }

        @Override
        public int compare(WritableComparable a, WritableComparable b) {
            CompositeKey k1 = (CompositeKey) a;
            CompositeKey k2 = (CompositeKey) b;

            int cmp = k1.getSlot().compareTo(k2.getSlot());
            if (cmp != 0) return cmp;

            return k1.getWord().compareTo(k2.getWord());
            // Ignore sourceType for grouping!
        }
    }

    // =====================================================================
    // MAPPER FOR STEP 3A OUTPUT
    // =====================================================================
    
    /**
     * Input: path<TAB>slot<TAB>word<TAB>count<TAB>pathSlotCount
     * (Step3A outputs: key=path\tslot, value=word\tcount\tpathSlotCount)
     */
    public static class DataMapper extends Mapper<LongWritable, Text, CompositeKey, Text> {

        private CompositeKey outKey = new CompositeKey();
        private Text outValue = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString().trim();
            if (line.isEmpty()) return;

            String[] parts = line.split(Constants.TAB);
            if (parts.length < 5) {
                context.getCounter("STEP3B", "INVALID_DATA_INPUT").increment(1);
                return;
            }

            String path = parts[0];
            String slot = parts[1];
            String word = parts[2];
            String count = parts[3];
            String pathSlotCount = parts[4];

            // sourceType = 1 (data - arrives SECOND)
            outKey.set(slot, word, 1);
            
            // Value format: D<TAB>path<TAB>count<TAB>pathSlotCount
            outValue.set(TYPE_DATA + Constants.TAB + path + Constants.TAB + count + Constants.TAB + pathSlotCount);

            context.write(outKey, outValue);
        }
    }

    // =====================================================================
    // MAPPER FOR SLOTWORD COUNTS
    // =====================================================================
    
    public static class SlotWordMapper extends Mapper<LongWritable, Text, CompositeKey, Text> {

        private CompositeKey outKey = new CompositeKey();
        private Text outValue = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString().trim();
            if (line.isEmpty()) return;

            String[] parts = line.split(Constants.TAB);
            if (parts.length < 3) {
                context.getCounter("STEP3B", "INVALID_SLOTWORD").increment(1);
                return;
            }

            String slot = parts[0];
            String word = parts[1];
            String slotWordCount = parts[2];

            // sourceType = 0 (slotWord count - arrives FIRST!)
            outKey.set(slot, word, 0);
            
            // Value format: S<TAB>slotWordCount
            outValue.set(TYPE_SLOTWORD + Constants.TAB + slotWordCount);

            context.write(outKey, outValue);
        }
    }

    // =====================================================================
    // REDUCER: Join and Compute MI
    // =====================================================================
    
    public static class MIReducer extends Reducer<CompositeKey, Text, Text, Text> {

        private long totalCount;
        private Text outKey = new Text();
        private Text outValue = new Text();

        @Override
        protected void setup(Context context) {
            totalCount = context.getConfiguration().getLong(TOTAL_COUNT_KEY, 0);
            if (totalCount == 0) {
                throw new RuntimeException("Total count not configured! Set " + TOTAL_COUNT_KEY);
            }
        }

        @Override
        protected void reduce(CompositeKey key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            String slot = key.getSlot();
            String word = key.getWord();
            long slotWordCount = -1;

            for (Text value : values) {
                String[] parts = value.toString().split(Constants.TAB);
                if (parts.length < 2) continue;
                
                String type = parts[0];

                if (type.equals(TYPE_SLOTWORD)) {
                    // SlotWord count (arrives FIRST!)
                    try {
                        slotWordCount = Long.parseLong(parts[1]);
                        context.getCounter("STEP3B", "SLOTWORD_COUNTS").increment(1);
                    } catch (NumberFormatException e) {
                        context.getCounter("STEP3B", "INVALID_SLOTWORD_COUNT").increment(1);
                    }

                } else if (type.equals(TYPE_DATA)) {
                    // Data record from Step 3A
                    if (parts.length < 4) continue;
                    
                    String path = parts[1];
                    long count;
                    long pathSlotCount;
                    
                    try {
                        count = Long.parseLong(parts[2]);
                        pathSlotCount = Long.parseLong(parts[3]);
                    } catch (NumberFormatException e) {
                        context.getCounter("STEP3B", "INVALID_COUNTS").increment(1);
                        continue;
                    }

                    if (slotWordCount > 0 && pathSlotCount > 0) {
                        // Compute MI: log2((count * total) / (pathSlotCount * slotWordCount))
                        double numerator = (double) count * totalCount;
                        double denominator = (double) pathSlotCount * slotWordCount;
                        double mi = Math.log(numerator / denominator) / Math.log(2);

                        // Only output positive MI values (filtering low-signal features)
                        if (mi > 0) {
                            // Output: path<TAB>slot<TAB>word<TAB>MI
                            outKey.set(path + Constants.TAB + slot);
                            outValue.set(word + Constants.TAB + String.format("%.6f", mi));
                            context.write(outKey, outValue);
                            context.getCounter("STEP3B", "MI_COMPUTED").increment(1);
                        } else {
                            context.getCounter("STEP3B", "MI_FILTERED_LOW").increment(1);
                        }
                    } else {
                        context.getCounter("STEP3B", "MISSING_SLOTWORD").increment(1);
                    }
                }
            }
        }
    }

    // =====================================================================
    // JOB CONFIGURATION
    // =====================================================================
    
    public static Job createJob(Configuration conf, String step3aOutput,
                                 String slotWordInput, String output,
                                 long totalCount) throws Exception {

        // Set total count in configuration
        conf.setLong(TOTAL_COUNT_KEY, totalCount);

        Job job = Job.getInstance(conf, "DIRT Step 3B - Compute MI (Secondary Sort)");

        job.setJarByClass(Step3B_JoinSlotWordAndComputeMI.class);

        // Multiple inputs with different mappers
        MultipleInputs.addInputPath(job, new Path(step3aOutput),
                                    TextInputFormat.class, DataMapper.class);
        MultipleInputs.addInputPath(job, new Path(slotWordInput),
                                    TextInputFormat.class, SlotWordMapper.class);

        job.setReducerClass(MIReducer.class);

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
