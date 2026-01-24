package com.example.utils;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

/**
 * Constants for DIRT Pipeline - IMPROVED VERSION
 * 
 * Added more comprehensive dependency relations based on Stanford Dependencies
 */
public class Constants {
    
    // ==================== POS TAGS ====================
    
    public static final Set<String> NOUN_TAGS = new HashSet<>(Arrays.asList(
        "NN", "NNS", "NNP", "NNPS"
    ));
    
    public static final Set<String> VERB_TAGS = new HashSet<>(Arrays.asList(
        "VB", "VBD", "VBG", "VBN", "VBP", "VBZ"
    ));
    
    public static final Set<String> PREP_TAGS = new HashSet<>(Arrays.asList(
        "IN", "TO"
    ));
    
    public static final Set<String> ADJ_TAGS = new HashSet<>(Arrays.asList(
        "JJ", "JJR", "JJS"
    ));
    
    public static final Set<String> ADV_TAGS = new HashSet<>(Arrays.asList(
        "RB", "RBR", "RBS"
    ));
    
    public static final Set<String> CONTENT_TAGS = new HashSet<>();
    static {
        CONTENT_TAGS.addAll(NOUN_TAGS);
        CONTENT_TAGS.addAll(VERB_TAGS);
        CONTENT_TAGS.addAll(ADJ_TAGS);
        CONTENT_TAGS.addAll(ADV_TAGS);
        CONTENT_TAGS.addAll(PREP_TAGS);
    }
    
    // ==================== AUXILIARY VERBS ====================
    
    public static final Set<String> AUX_VERBS = new HashSet<>(Arrays.asList(
        // Be verbs
        "be", "been", "being", "is", "are", "was", "were", "am",
        // Have verbs
        "have", "has", "had", "having",
        // Do verbs (sometimes we want to keep these)
        "do", "does", "did", "doing",
        // Modal verbs
        "will", "would", "shall", "should", 
        "may", "might", "can", "could", "must",
        // Contractions
        "'s", "'re", "'ve", "'d", "'ll", "'m"
    ));
    
    // ==================== DEPENDENCY RELATIONS ====================
    
    /**
     * Subject relations (typically SlotX)
     * Extended to include more Stanford dependency types
     */
    public static final Set<String> SUBJECT_RELATIONS = new HashSet<>(Arrays.asList(
        "nsubj",      // Nominal subject
        "nsubjpass",  // Passive nominal subject
        "csubj",      // Clausal subject
        "csubjpass",  // Passive clausal subject
        "agent",      // Agent in passive (by-phrase)
        "expl"        // Expletive (there, it)
    ));
    
    /**
     * Object relations (typically SlotY)
     * Extended to include more types
     */
    public static final Set<String> OBJECT_RELATIONS = new HashSet<>(Arrays.asList(
        "dobj",       // Direct object
        "iobj",       // Indirect object
        "pobj",       // Object of preposition
        "acomp",      // Adjectival complement
        "attr",       // Attribute
        "ccomp",      // Clausal complement
        "xcomp"       // Open clausal complement (controlled)
    ));
    
    /**
     * Functional marker relations (not content words)
     * From Appendix A of Syntactic N-Grams documentation
     */
    public static final Set<String> FUNCTIONAL_RELATIONS = new HashSet<>(Arrays.asList(
        "det", "poss", "neg", "aux", "auxpass", "ps", "mark", "complm", "prt"
    ));
    
    /**
     * Preposition relations in collapsed format (prep_X)
     * These are commonly used in Stanford collapsed dependencies
     */
    public static final Set<String> COMMON_PREP_RELATIONS = new HashSet<>(Arrays.asList(
        "prep_to", "prep_for", "prep_from", "prep_in", "prep_with", "prep_of",
        "prep_into", "prep_by", "prep_as", "prep_against", "prep_during",
        "prep_after", "prep_through", "prep_on", "prep_at", "prep_about",
        "prep_over", "prep_under", "prep_between", "prep_among", "prep_within",
        "prep_without", "prep_before", "prep_since", "prep_until", "prep_upon",
        "prep_like", "prep_across", "prep_along", "prep_around", "prep_behind",
        "prep_below", "prep_beneath", "prep_beside", "prep_beyond", "prep_near",
        "prep_off", "prep_out", "prep_outside", "prep_throughout"
    ));
    
    // ==================== SLOT NAMES ====================
    
    public static final String SLOT_X = "SlotX";
    public static final String SLOT_Y = "SlotY";
    
    // ==================== DELIMITERS ====================
    
    public static final String TAB = "\t";
    public static final String SPACE = " ";
    public static final String SLASH = "/";
    public static final String COLON = ":";
    public static final String COMMA = ",";
    public static final String UNDERSCORE = "_";
    
    // ==================== SPECIAL KEYS ====================
    
    public static final String TOTAL_COUNT_KEY = "TOTAL";
    
    // ==================== LIMITS ====================
    
    /**
     * Maximum features per slot (to prevent memory issues)
     * Increased from 10000 to allow better coverage
     */
    public static final int MAX_FEATURES_PER_SLOT = 10000;
    
    // ==================== HELPER METHODS ====================
    
    public static boolean isNoun(String posTag) {
        return NOUN_TAGS.contains(posTag);
    }
    
    public static boolean isVerb(String posTag) {
        return VERB_TAGS.contains(posTag);
    }
    
    public static boolean isPreposition(String posTag) {
        return PREP_TAGS.contains(posTag);
    }
    
    public static boolean isContentWord(String posTag) {
        return CONTENT_TAGS.contains(posTag);
    }
    
    public static boolean isAuxiliaryVerb(String word) {
        if (word == null) return false;
        return AUX_VERBS.contains(word.toLowerCase());
    }
    
    public static boolean isSubjectRelation(String depRelation) {
        return SUBJECT_RELATIONS.contains(depRelation);
    }
    
    public static boolean isObjectRelation(String depRelation) {
        if (OBJECT_RELATIONS.contains(depRelation)) return true;
        // Also check for prepositional relations
        if (depRelation != null && depRelation.startsWith("prep_")) return true;
        return false;
    }
    
    public static boolean isFunctionalRelation(String depRelation) {
        return FUNCTIONAL_RELATIONS.contains(depRelation);
    }
    
    /**
     * Check if a relation is a prepositional relation
     */
    public static boolean isPrepositionalRelation(String depRelation) {
        return depRelation != null && depRelation.startsWith("prep_");
    }
}
