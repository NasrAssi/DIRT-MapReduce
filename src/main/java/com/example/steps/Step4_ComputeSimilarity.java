package com.example.steps;

import java.io.BufferedReader;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.FileReader;
import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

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
import com.example.utils.Stemmer;

/**
 * Step 4: Compute Similarity (Corrected & Optimized)
 * * Logic:
 * 1. Merges Link Data + Similarity into one job (4-Step Pipeline).
 * 2. Uses Secondary Sort on (PairID, Type, Word) to ensure Streaming works.
 */
public class Step4_ComputeSimilarity {

    // =====================================================================
    // COMPOSITE KEY: (PairID, Type, Word)
    // We MUST include Word in the key so the Reducer receives sorted data.
    // =====================================================================
    public static class SimKey implements WritableComparable<SimKey> {
        int pairId;
        int type;   // 0 = Metadata, 1 = Feature
        String word; // Required for Secondary Sort!

        public SimKey() {}
        public void set(int p, int t, String w) { pairId=p; type=t; word=w; }
        
        @Override public void write(DataOutput out) throws IOException { 
            out.writeInt(pairId); out.writeInt(type); out.writeUTF(word); 
        }
        @Override public void readFields(DataInput in) throws IOException { 
            pairId=in.readInt(); type=in.readInt(); word=in.readUTF(); 
        }
        
        @Override public int compareTo(SimKey o) {
            // 1. Sort by Pair ID
            int cmp = Integer.compare(this.pairId, o.pairId);
            if(cmp != 0) return cmp;
            
            // 2. Sort by Type (Metadata 0 before Features 1)
            cmp = Integer.compare(this.type, o.type);
            if(cmp != 0) return cmp;
            
            // 3. Sort by Word (Crucial for streaming reducer!)
            return this.word.compareTo(o.word);
        }
    }

    public static class SimPartitioner extends Partitioner<SimKey, Text> {
        @Override
        public int getPartition(SimKey k, Text v, int n) { 
            // Partition ONLY by PairID so all data for a pair goes to one reducer
            return (k.pairId & Integer.MAX_VALUE) % n; 
        }
    }

    public static class SimGrouping extends WritableComparator {
        protected SimGrouping() { super(SimKey.class, true); }
        @Override
        public int compare(WritableComparable a, WritableComparable b) {
            // Group ONLY by PairID (ignore word/type here)
            return Integer.compare(((SimKey)a).pairId, ((SimKey)b).pairId);
        }
    }

    // =====================================================================
    // MAPPER 1: Feature Mapper (Map-Side Join)
    // =====================================================================
    public static class FeatureMapper extends Mapper<LongWritable, Text, SimKey, Text> {
        
        private Map<String, List<Request>> testIndex = new HashMap<>();
        private SimKey outKey = new SimKey();
        private Text outValue = new Text();

        private static class Request {
            int pairId;
            int index;        // 0 or 1
            boolean reversed;

            Request(int p, int i, boolean r) { pairId=p; index=i; reversed=r; }
        }

        @Override
        protected void setup(Context context) throws IOException {
            URI[] cacheFiles = context.getCacheFiles();
            if (cacheFiles != null) {
                for (URI fileUri : cacheFiles) {
                    Path filePath = new Path(fileUri.getPath());
                    loadTestFile(filePath.getName(), context);
                }
            }
        }

        private void loadTestFile(String localFileName, Context context) throws IOException {
            try (BufferedReader br = new BufferedReader(new FileReader(localFileName))) {
                String line;
                while ((line = br.readLine()) != null) {
                    String[] parts = line.split(Constants.TAB);
                    if (parts.length < 2) continue;
                    
                    int pairId = Math.abs(line.hashCode());
                    indexPredicate(parts[0], pairId, 0);
                    indexPredicate(parts[1], pairId, 1);
                }
            }
            context.getCounter("STEP4", "TEST_FILES_LOADED").increment(1);
        }

        private void indexPredicate(String pred, int pid, int idx) {
            String[] tokens = pred.split(" ");
            String verb = null;
            boolean reversed = (tokens.length > 0 && tokens[0].equals("Y"));

            for (String t : tokens) {
                if (t.equals("X") || t.equals("Y") || Constants.isAuxiliaryVerb(t)) continue;
                verb = t; 
                break;
            }

            if (verb != null) {
                String stemmed = Stemmer.stemWord(verb.toLowerCase());
                if (!stemmed.isEmpty()) {
                    testIndex.computeIfAbsent(stemmed, k -> new ArrayList<>())
                             .add(new Request(pid, idx, reversed));
                }
            }
        }

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            
            String line = value.toString();
            String[] parts = line.split(Constants.TAB);
            if (parts.length < 4) return;

            String path = parts[0];
            String rootVerb = path.split(Constants.COLON)[0];
            List<Request> requests = testIndex.get(rootVerb);
            
            if (requests != null) {
                String slot = parts[1];
                String word = parts[2];
                String mi = parts[3];

                for (Request r : requests) {
                    String effectiveSlot = slot;
                    if (r.reversed) {
                        if (slot.equals(Constants.SLOT_X)) effectiveSlot = Constants.SLOT_Y;
                        else if (slot.equals(Constants.SLOT_Y)) effectiveSlot = Constants.SLOT_X;
                    }

                    // KEY: (pairId, type=1, word)
                    // We include word here for Sorting, but GroupingComparator ignores it.
                    outKey.set(r.pairId, 1, word);
                    
                    // VALUE: index:slot:mi (Word is already in key)
                    outValue.set(r.index + Constants.COLON + 
                               effectiveSlot + Constants.COLON + mi);
                    
                    context.write(outKey, outValue);
                }
                context.getCounter("STEP4", "MATCHED_FEATURES").increment(1);
            }
        }
    }

    // =====================================================================
    // MAPPER 2: Metadata Mapper
    // =====================================================================
    public static class MetaMapper extends Mapper<LongWritable, Text, SimKey, Text> {
        SimKey k = new SimKey();
        Text v = new Text();
        
        @Override protected void map(LongWritable key, Text value, Context context) 
                throws IOException, InterruptedException {
            String line = value.toString();
            if (line.trim().isEmpty()) return;
            
            // KEY: (pairId, type=0, empty_word)
            // Type 0 ensures it comes before Type 1
            k.set(Math.abs(line.hashCode()), 0, "");
            v.set(line);
            context.write(k, v);
        }
    }

    // =====================================================================
    // REDUCER: Compute Similarity
    // =====================================================================
    public static class SimReducer extends Reducer<SimKey, Text, Text, Text> {
        
        private static final int MAX_ENTRIES_PER_WORD = 2000;

        @Override
        protected void reduce(SimKey key, Iterable<Text> values, Context context) 
                throws IOException, InterruptedException {
            
            String pairInfo = "UNKNOWN";
            boolean metaFound = false;
            
            double numX = 0, den1X = 0, den2X = 0;
            double numY = 0, den1Y = 0, den2Y = 0;

            String prevWord = null;
            double mi1X = 0, mi1Y = 0, mi2X = 0, mi2Y = 0;
            int currentWordCount = 0;

            for(Text val : values) {
                String s = val.toString();
                
                // Metadata (type=0)
                if(key.type == 0) {
                    pairInfo = s;
                    metaFound = true;
                    continue;
                }

                // Features (type=1)
                // Format: index:slot:mi
                String[] p = s.split(":");
                if (p.length < 3) continue;
                
                // We get the word from the Key, which guarantees it is valid
                String word = key.word;
                
                int idx = Integer.parseInt(p[0]); 
                String slot = p[1];
                double mi = Double.parseDouble(p[2]);

                // Word boundary detection (Safe because input is sorted by word)
                if(prevWord != null && !word.equals(prevWord)) {
                    if(mi1X > 0 && mi2X > 0) numX += (mi1X + mi2X);
                    if(mi1Y > 0 && mi2Y > 0) numY += (mi1Y + mi2Y);
                    
                    // Reset accumulators
                    mi1X=0; mi1Y=0; mi2X=0; mi2Y=0;
                    currentWordCount = 0;
                }
                prevWord = word;

                if (++currentWordCount > MAX_ENTRIES_PER_WORD) {
                    context.getCounter("STEP4", "WORD_OVERFLOW").increment(1);
                    continue;
                }

                if (idx == 0) {
                    if (slot.equals(Constants.SLOT_X)) { den1X += mi; mi1X = mi; }
                    else { den1Y += mi; mi1Y = mi; }
                } else {
                    if (slot.equals(Constants.SLOT_X)) { den2X += mi; mi2X = mi; }
                    else { den2Y += mi; mi2Y = mi; }
                }
            }
            
            // Flush last word
            if(mi1X > 0 && mi2X > 0) numX += (mi1X + mi2X);
            if(mi1Y > 0 && mi2Y > 0) numY += (mi1Y + mi2Y);

            // Final similarity
            double simX = (den1X + den2X > 0) ? numX / (den1X + den2X) : 0;
            double simY = (den1Y + den2Y > 0) ? numY / (den1Y + den2Y) : 0;
            double totalSim = Math.sqrt(simX * simY);

            if (metaFound && totalSim > 0) {
                context.write(new Text(pairInfo), new Text(String.format("%.6f", totalSim)));
            }
        }
    }
    
    // =====================================================================
    // JOB CONFIGURATION
    // =====================================================================
    public static Job createJob(Configuration conf, String miInput, 
                                String posPreds, String negPreds, 
                                String output) throws Exception {
        
        Job job = Job.getInstance(conf, "DIRT Step 4 - Compute Similarity");
        job.setJarByClass(Step4_ComputeSimilarity.class);
        
        MultipleInputs.addInputPath(job, new Path(miInput), 
            TextInputFormat.class, FeatureMapper.class);
            
        MultipleInputs.addInputPath(job, new Path(posPreds), 
            TextInputFormat.class, MetaMapper.class);
        MultipleInputs.addInputPath(job, new Path(negPreds), 
            TextInputFormat.class, MetaMapper.class);
        
        job.setReducerClass(SimReducer.class);
        
        job.setMapOutputKeyClass(SimKey.class);
        job.setMapOutputValueClass(Text.class);
        job.setPartitionerClass(SimPartitioner.class);
        job.setGroupingComparatorClass(SimGrouping.class);
        
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        
        FileOutputFormat.setOutputPath(job, new Path(output));

        try {
            job.addCacheFile(new URI(posPreds));
            job.addCacheFile(new URI(negPreds));
        } catch (Exception e) {
            System.err.println("Error adding files to cache.");
            throw e;
        }

        return job;
    }
}