package com.example.steps;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

import com.example.utils.Constants;
import com.example.utils.Stemmer;

/**
 * Step 1: Extract (path, slot, word) triples from biarc data
 * * Corrections:
 * - Added relation normalization (nsubjpass -> nsubj, etc.) to match Step 4 lookups.
 */
public class Step1_ExtractTriples {

    // ==================== MAPPER ====================
    
    public static class TripleMapper extends Mapper<LongWritable, Text, Text, LongWritable> {

        private Text outKey = new Text();
        private LongWritable outValue = new LongWritable();

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString().trim();
            if (line.isEmpty()) return;

            String[] fields = line.split(Constants.TAB);
            if (fields.length < 3) {
                context.getCounter("DIRT", "INVALID_LINE_FORMAT").increment(1);
                return;
            }

            // Parse the count
            long count;
            try {
                count = Long.parseLong(fields[2].trim());
            } catch (NumberFormatException e) {
                context.getCounter("DIRT", "INVALID_COUNT").increment(1);
                return;
            }

            // Parse the syntactic n-gram
            String syntacticNgram = fields[1];
            String[] tokenStrings = syntacticNgram.split(Constants.SPACE);
            
            List<Token> tokens = new ArrayList<>();
            for (String tokenStr : tokenStrings) {
                Token token = parseToken(tokenStr);
                if (token != null) {
                    token.index = tokens.size();  // 0-indexed
                    tokens.add(token);
                }
            }

            if (tokens.size() < 2) {
                context.getCounter("DIRT", "TOO_FEW_TOKENS").increment(1);
                return;
            }

            // Find root verb (headIndex = 0 means it's the root)
            Token rootVerb = null;
            for (Token token : tokens) {
                if (token.headIndex == 0 && Constants.isVerb(token.pos)) {
                    rootVerb = token;
                    break;
                }
            }

            if (rootVerb == null) {
                context.getCounter("DIRT", "NO_ROOT_VERB").increment(1);
                return;
            }

            // Skip auxiliary verbs
            if (Constants.isAuxiliaryVerb(rootVerb.word)) {
                context.getCounter("DIRT", "AUXILIARY_VERB_SKIPPED").increment(1);
                return;
            }

            // Find noun slots connected to the verb
            SlotFiller slotX = null;
            SlotFiller slotY = null;

            for (Token token : tokens) {
                if (!Constants.isNoun(token.pos)) {
                    continue;
                }

                // Check direct connection to verb (headIndex is 1-indexed)
                if (token.headIndex == rootVerb.index + 1) {
                    String slotType = getSlotType(token.depLabel);
                    if (slotType != null) {

                        // Normalize relations so Step 4 can find them
                        String normalizedRelation = token.depLabel;
                        
                        // Force all subjects (nsubjpass, agent, etc.) to "nsubj"
                        if (Constants.isSubjectRelation(normalizedRelation)) {
                            normalizedRelation = "nsubj";
                        }
                        // Force all direct objects to "dobj"
                        else if (normalizedRelation.equals("dobj") || normalizedRelation.equals("nsubjpass")) {
                            normalizedRelation = "dobj";
                        }

                        SlotFiller sf = new SlotFiller(slotType, normalizedRelation, token.word);
                        if (slotType.equals(Constants.SLOT_X) && slotX == null) {
                            slotX = sf;
                        } else if (slotType.equals(Constants.SLOT_Y) && slotY == null) {
                            slotY = sf;
                        }
                    }
                }
                // Check connection via preposition (noun -> prep -> verb)
                else {
                    Token head = getTokenByPosition(tokens, token.headIndex);
                    if (head != null && Constants.isPreposition(head.pos)) {
                        // Check if preposition connects to verb
                        if (head.headIndex == rootVerb.index + 1) {
                            String prepWord = head.word.toLowerCase();
                            String relation = "prep_" + prepWord;
                            // Prepositional objects are SlotY
                            if (slotY == null) {
                                slotY = new SlotFiller(Constants.SLOT_Y, relation, token.word);
                            }
                        }
                    }
                }
            }

            // Need both SlotX and SlotY
            if (slotX == null || slotY == null) {
                context.getCounter("DIRT", "INCOMPLETE_SLOTS").increment(1);
                return;
            }

            // Stem the verb
            String stemmedVerb = Stemmer.stemWord(rootVerb.word);
            if (stemmedVerb == null || stemmedVerb.isEmpty()) {
                context.getCounter("DIRT", "EMPTY_STEMMED_VERB").increment(1);
                return;
            }

            // Stem the slot filler words
            String stemmedWordX = Stemmer.stemWord(slotX.word);
            String stemmedWordY = Stemmer.stemWord(slotY.word);

            if (stemmedWordX == null || stemmedWordX.isEmpty() ||
                stemmedWordY == null || stemmedWordY.isEmpty()) {
                context.getCounter("DIRT", "EMPTY_STEMMED_WORD").increment(1);
                return;
            }

            // Skip if both slots have the same word (not useful for inference)
            if (stemmedWordX.equals(stemmedWordY)) {
                context.getCounter("DIRT", "SAME_WORD_BOTH_SLOTS").increment(1);
                return;
            }

            // Build path: stemmedVerb:slotXRelation:slotYRelation
            String path = stemmedVerb + Constants.COLON + slotX.relation + Constants.COLON + slotY.relation;

            outValue.set(count);

            // Emit SlotX triple
            outKey.set(path + Constants.TAB + Constants.SLOT_X + Constants.TAB + stemmedWordX);
            context.write(outKey, outValue);

            // Emit SlotY triple
            outKey.set(path + Constants.TAB + Constants.SLOT_Y + Constants.TAB + stemmedWordY);
            context.write(outKey, outValue);

            context.getCounter("DIRT", "TRIPLES_EMITTED").increment(2);
        }

        private Token parseToken(String tokenStr) {
            String[] parts = tokenStr.split(Constants.SLASH);
            if (parts.length < 4) return null;

            Token token = new Token();
            token.word = parts[0].toLowerCase();
            if (token.word.isEmpty()) return null;
            
            token.pos = parts[1];
            token.depLabel = parts[2];
            try {
                token.headIndex = Integer.parseInt(parts[3]);
            } catch (NumberFormatException e) {
                return null;
            }
            return token;
        }

        private Token getTokenByPosition(List<Token> tokens, int position) {
            int index = position - 1;  // Convert to 0-based
            if (index >= 0 && index < tokens.size()) {
                return tokens.get(index);
            }
            return null;
        }

        private String getSlotType(String depLabel) {
            if (Constants.isSubjectRelation(depLabel)) {
                return Constants.SLOT_X;
            }
            if (Constants.isObjectRelation(depLabel)) {
                return Constants.SLOT_Y;
            }
            return null;
        }
    }

    // ==================== INNER CLASSES ====================

    static class Token {
        String word;
        String pos;
        String depLabel;
        int headIndex;  // 1-indexed (0 = root)
        int index;      // 0-indexed position in token list
    }

    static class SlotFiller {
        String slotType;   
        String relation;   
        String word;      

        SlotFiller(String slotType, String relation, String word) {
            this.slotType = slotType;
            this.relation = relation;
            this.word = word;
        }
    }

    // ==================== REDUCER ====================

    public static class SumReducer extends Reducer<Text, LongWritable, Text, LongWritable> {
        private LongWritable result = new LongWritable();

        @Override
        protected void reduce(Text key, Iterable<LongWritable> values, Context context)
                throws IOException, InterruptedException {
            long sum = 0;
            for (LongWritable val : values) {
                sum += val.get();
            }
            result.set(sum);
            context.write(key, result);
        }
    }

    // ==================== JOB CONFIGURATION ====================

    public static Job createJob(Configuration conf, String input, String output) throws Exception {
        Job job = Job.getInstance(conf, "DIRT Step 1 - Extract Triples");
        job.setJarByClass(Step1_ExtractTriples.class);
        
        job.setMapperClass(TripleMapper.class);
        job.setCombinerClass(SumReducer.class);
        job.setReducerClass(SumReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);

        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);

        for (String path : input.split(Constants.COMMA)) {
            FileInputFormat.addInputPath(job, new Path(path.trim()));
        }
        FileOutputFormat.setOutputPath(job, new Path(output));

        return job;
    }
}