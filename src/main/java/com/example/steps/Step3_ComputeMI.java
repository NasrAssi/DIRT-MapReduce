package com.example.steps;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;

import com.example.utils.Constants;

public class Step3_ComputeMI {

    public static class MIMapper extends Mapper<LongWritable, Text, Text, Text> {
        
        private Map<String, Long> pathSlotCounts = new HashMap<>();
        private Map<String, Long> slotWordCounts = new HashMap<>();
        private long totalCount = 0;
        
        private Text outputKey = new Text();
        private Text outputValue = new Text();
        
        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            Configuration conf = context.getConfiguration();
            String step2Output = conf.get("step2Output");
            
            try {
                FileSystem fs = FileSystem.get(new URI(step2Output), conf);
                
                // Load ALL pathSlot files
                FileStatus[] pathSlotFiles = fs.globStatus(new Path(step2Output + "/pathSlot-r-*"));
                if (pathSlotFiles != null) {
                    for (FileStatus file : pathSlotFiles) {
                        loadPathSlotCounts(fs, file.getPath());
                    }
                }
                context.getCounter("DIRT_STEP3", "PATH_SLOT_ENTRIES").increment(pathSlotCounts.size());
                
                // Load ALL slotWord files
                FileStatus[] slotWordFiles = fs.globStatus(new Path(step2Output + "/slotWord-r-*"));
                if (slotWordFiles != null) {
                    for (FileStatus file : slotWordFiles) {
                        loadSlotWordCounts(fs, file.getPath());
                    }
                }
                context.getCounter("DIRT_STEP3", "SLOT_WORD_ENTRIES").increment(slotWordCounts.size());
                
                // Load ALL total files
                FileStatus[] totalFiles = fs.globStatus(new Path(step2Output + "/total-r-*"));
                if (totalFiles != null) {
                    for (FileStatus file : totalFiles) {
                        loadTotalCount(fs, file.getPath());
                    }
                }
                context.getCounter("DIRT_STEP3", "TOTAL_COUNT").increment(totalCount);
                
            } catch (Exception e) {
                throw new IOException("Failed to load Step 2 counts: " + e.getMessage(), e);
            }
        }
        
        private void loadPathSlotCounts(FileSystem fs, Path path) throws IOException {
            BufferedReader reader = new BufferedReader(new InputStreamReader(fs.open(path)));
            String line;
            while ((line = reader.readLine()) != null) {
                String[] parts = line.split(Constants.TAB);
                if (parts.length >= 2) {
                    // Format: path<TAB>slot<TAB>count  OR  path\tslot<TAB>count
                    String key;
                    long count;
                    if (parts.length == 3) {
                        key = parts[0] + Constants.TAB + parts[1];
                        count = Long.parseLong(parts[2].trim());
                    } else {
                        // Key might already include tab
                        key = parts[0];
                        count = Long.parseLong(parts[1].trim());
                    }
                    pathSlotCounts.merge(key, count, Long::sum);
                }
            }
            reader.close();
        }
        
        private void loadSlotWordCounts(FileSystem fs, Path path) throws IOException {
            BufferedReader reader = new BufferedReader(new InputStreamReader(fs.open(path)));
            String line;
            while ((line = reader.readLine()) != null) {
                String[] parts = line.split(Constants.TAB);
                if (parts.length >= 2) {
                    String key;
                    long count;
                    if (parts.length == 3) {
                        key = parts[0] + Constants.TAB + parts[1];
                        count = Long.parseLong(parts[2].trim());
                    } else {
                        key = parts[0];
                        count = Long.parseLong(parts[1].trim());
                    }
                    slotWordCounts.merge(key, count, Long::sum);
                }
            }
            reader.close();
        }
        
        private void loadTotalCount(FileSystem fs, Path path) throws IOException {
            BufferedReader reader = new BufferedReader(new InputStreamReader(fs.open(path)));
            String line;
            while ((line = reader.readLine()) != null) {
                String[] parts = line.split(Constants.TAB);
                if (parts.length >= 2) {
                    totalCount += Long.parseLong(parts[parts.length - 1].trim());
                }
            }
            reader.close();
        }
        
        @Override
        public void map(LongWritable key, Text value, Context context) 
                throws IOException, InterruptedException {
            
            String line = value.toString();
            if (line == null || line.isEmpty()) return;
            
            try {
                // Input: path<TAB>slot<TAB>word<TAB>count
                String[] parts = line.split(Constants.TAB);
                if (parts.length < 4) return;
                
                String path = parts[0];
                String slot = parts[1];
                String word = parts[2];
                long count = Long.parseLong(parts[3].trim());
                
                // Get counts for MI calculation
                String pathSlotKey = path + Constants.TAB + slot;
                String slotWordKey = slot + Constants.TAB + word;
                
                Long pathSlotCount = pathSlotCounts.get(pathSlotKey);
                Long slotWordCount = slotWordCounts.get(slotWordKey);
                
                if (pathSlotCount == null || slotWordCount == null || totalCount == 0) {
                    context.getCounter("DIRT_STEP3", "MISSING_COUNTS").increment(1);
                    return;
                }
                
                // Calculate MI: log2( (count * total) / (pathSlot * slotWord) )
                double mi = Math.log((double) count * totalCount / 
                                    ((double) pathSlotCount * slotWordCount)) / Math.log(2);
                
                // Emit: (path, slot) -> (word:mi)
                outputKey.set(path + Constants.TAB + slot);
                outputValue.set(word + Constants.COLON + mi);
                context.write(outputKey, outputValue);
                
                context.getCounter("DIRT_STEP3", "MI_COMPUTED").increment(1);
                
            } catch (Exception e) {
                context.getCounter("DIRT_STEP3", "ERRORS").increment(1);
            }
        }
    }

    public static class MIReducer extends Reducer<Text, Text, Text, Text> {
        
        private Text outputValue = new Text();
        
        @Override
        public void reduce(Text key, Iterable<Text> values, Context context) 
                throws IOException, InterruptedException {
            
            // Combine all word:mi pairs for this path+slot
            StringBuilder sb = new StringBuilder();
            boolean first = true;
            
            for (Text value : values) {
                if (!first) {
                    sb.append(Constants.COMMA);
                }
                sb.append(value.toString());
                first = false;
            }
            
            outputValue.set(sb.toString());
            context.write(key, outputValue);
            
            context.getCounter("DIRT_STEP3", "FEATURE_VECTORS").increment(1);
        }
    }
}