package com.example;

import java.io.BufferedReader;
import java.io.InputStreamReader;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import com.example.steps.Step1_ExtractTriples;
import com.example.steps.Step2_AggregateCounts;
import com.example.steps.Step3A_JoinPathSlot;
import com.example.steps.Step3B_JoinSlotWordAndComputeMI;
import com.example.steps.Step4_ComputeSimilarity;
import com.example.utils.Constants;

/**
 * Main Driver for DIRT Pipeline (4-Step Architecture)
 */
public class MainDriver extends Configured implements Tool {

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 4) {
            System.err.println("Usage: MainDriver <input> <output> <positivePreds> <negativePreds>");
            return 1;
        }

        String input = args[0];
        String outputBase = args[1];
        String positivePreds = args[2];
        String negativePreds = args[3];

        Configuration conf = getConf();
        
        // Define output paths
        String step1Output = outputBase + "/step1-triples";
        String step2Output = outputBase + "/step2-counts";
        String step3aOutput = outputBase + "/step3a-join-pathslot";
        String step3bOutput = outputBase + "/step3b-mi";
        // Step 4 is the final output
        String step4Output = outputBase + "/step4-final-analysis"; 

        long startTime = System.currentTimeMillis();

        printHeader("DIRT Pipeline - 4-Step Architecture");
        System.out.println("Input:          " + input);
        System.out.println("Output Base:    " + outputBase);
        System.out.println("Positive Preds: " + positivePreds);
        System.out.println("Negative Preds: " + negativePreds);
        System.out.println();

        FileSystem fs = FileSystem.get(new Path(outputBase).toUri(), conf);

        // ================================================================
        // STEP 1: Extract Triples
        // ================================================================
        printStepHeader(1, "Extract Triples from Biarcs");
        
        if (fs.exists(new Path(step1Output))) {
            System.out.println("Output exists, skipping...");
        } else {
            Job job1 = Step1_ExtractTriples.createJob(conf, input, step1Output);
            if (!job1.waitForCompletion(true)) return 1;
            printJobStats(job1, "Step 1");
        }

        // ================================================================
        // STEP 2: Aggregate Counts
        // ================================================================
        printStepHeader(2, "Aggregate Counts (pathSlot, slotWord, total)");

        if (fs.exists(new Path(step2Output))) {
            System.out.println("Output exists, skipping...");
        } else {
            Job job2 = Step2_AggregateCounts.createJob(conf, step1Output, step2Output);
            if (!job2.waitForCompletion(true)) return 1;
            printJobStats(job2, "Step 2");
        }

        // ================================================================
        // Read total count (Required for Step 3B)
        // ================================================================
        long totalCount = readTotalCount(conf, step2Output);
        System.out.println("\n*** Total count |*, *, *| = " + String.format("%,d", totalCount) + " ***\n");

        // ================================================================
        // STEP 3A: Join with PathSlot (Secondary Sort)
        // ================================================================
        printStepHeader(3, "A - Join Triples with PathSlot Counts");

        String pathSlotInput = step2Output + "/pathSlot-r-*";
        
        if (fs.exists(new Path(step3aOutput))) {
            System.out.println("Output exists, skipping...");
        } else {
            Job job3a = Step3A_JoinPathSlot.createJob(conf, step1Output, pathSlotInput, step3aOutput);
            if (!job3a.waitForCompletion(true)) return 1;
            printJobStats(job3a, "Step 3A");
        }

        // ================================================================
        // STEP 3B: Join with SlotWord + Compute MI (Secondary Sort)
        // ================================================================
        printStepHeader(3, "B - Join with SlotWord + Compute MI");

        String slotWordInput = step2Output + "/slotWord-r-*";
        
        if (fs.exists(new Path(step3bOutput))) {
            System.out.println("Output exists, skipping...");
        } else {
            Job job3b = Step3B_JoinSlotWordAndComputeMI.createJob(
                conf, step3aOutput, slotWordInput, step3bOutput, totalCount);
            if (!job3b.waitForCompletion(true)) return 1;
            printJobStats(job3b, "Step 3B");
        }

        // ================================================================
        // STEP 4: Compute Similarity (Merged Steps 4+5)
        // ================================================================
        printStepHeader(4, "Compute Similarity (Link + Calc)");

        if (fs.exists(new Path(step4Output))) {
            System.out.println("Output exists, skipping...");
        } else {
            Job job4 = Step4_ComputeSimilarity.createJob(conf, step3bOutput, positivePreds, negativePreds, step4Output);
            
            if (!job4.waitForCompletion(true)) {
                System.err.println("Step 4 FAILED!");
                return 1;
            }
            printJobStats(job4, "Step 4");
        }

        // ================================================================
        // DONE
        // ================================================================
        long totalTime = System.currentTimeMillis() - startTime;
        
        printHeader("PIPELINE COMPLETED SUCCESSFULLY!");
        System.out.println("Total execution time: " + formatTime(totalTime));
        System.out.println();
        System.out.println("Output locations:");
        System.out.println("  Triples:       " + step1Output);
        System.out.println("  Counts:        " + step2Output);
        System.out.println("  Join PathSlot: " + step3aOutput);
        System.out.println("  MI Values:     " + step3bOutput);
        System.out.println("  Final Sim:     " + step4Output);
        System.out.println();
        System.out.println("Final results: " + step4Output + "/part-r-00000");

        return 0;
    }

    private long readTotalCount(Configuration conf, String step2Output) throws Exception {
        Path pattern = new Path(step2Output + "/total-r-*");
        FileSystem fs = FileSystem.get(pattern.toUri(), conf);
        FileStatus[] files = fs.globStatus(pattern);

        if (files == null || files.length == 0) {
            throw new RuntimeException("No total count files found at: " + pattern);
        }

        long total = 0;
        for (FileStatus status : files) {
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(fs.open(status.getPath())))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    String[] parts = line.split(Constants.TAB);
                    if (parts.length >= 2 && parts[0].equals(Constants.TOTAL_COUNT_KEY)) {
                        total += Long.parseLong(parts[1].trim());
                    }
                }
            }
        }
        if (total == 0) throw new RuntimeException("Total count is 0!");
        return total;
    }

    private void printJobStats(Job job, String stepName) throws Exception {
        System.out.println();
        System.out.println(stepName + " completed successfully!");
        long mapInput = job.getCounters().findCounter("org.apache.hadoop.mapreduce.TaskCounter", "MAP_INPUT_RECORDS").getValue();
        long mapOutput = job.getCounters().findCounter("org.apache.hadoop.mapreduce.TaskCounter", "MAP_OUTPUT_RECORDS").getValue();
        long reduceOutput = job.getCounters().findCounter("org.apache.hadoop.mapreduce.TaskCounter", "REDUCE_OUTPUT_RECORDS").getValue();
        System.out.println("  Map input:     " + String.format("%,d", mapInput));
        System.out.println("  Map output:    " + String.format("%,d", mapOutput));
        System.out.println("  Reduce output: " + String.format("%,d", reduceOutput));
    }

    private void printHeader(String title) {
        System.out.println();
        System.out.println(repeat("=", 70));
        System.out.println("  " + title);
        System.out.println(repeat("=", 70));
        System.out.println();
    }

    private void printStepHeader(int step, String description) {
        System.out.println();
        System.out.println(repeat("-", 70));
        System.out.println("STEP " + step + ": " + description);
        System.out.println(repeat("-", 70));
    }

    private String repeat(String str, int count) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < count; i++) sb.append(str);
        return sb.toString();
    }

    private String formatTime(long millis) {
        long seconds = millis / 1000;
        long minutes = seconds / 60;
        long hours = minutes / 60;
        seconds = seconds % 60;
        minutes = minutes % 60;
        if (hours > 0) return String.format("%d:%02d:%02d", hours, minutes, seconds);
        return String.format("%d:%02d", minutes, seconds);
    }

    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(new Configuration(), new MainDriver(), args);
        System.exit(exitCode);
    }
}