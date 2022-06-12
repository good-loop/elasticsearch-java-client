
package com.winterwell.es;

import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;

/**
 * @deprecated Status: not ready yet!
 * 
 * A field marker for "ElasticSearch should exclude this from _source"
 * 
 * Usage: This will NOT do anything by itself!
 * You'll need reflection code to spot annotations and make ES mappings.
 * AppUtils.initESMappings() does this.
 *
 * @see ESNoIndex
 * @author daniel
 *
 */
@Retention(RetentionPolicy.RUNTIME)
public @interface ESExclude {

}
