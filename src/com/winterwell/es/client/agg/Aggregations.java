/**
 * 
 */
package com.winterwell.es.client.agg;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import com.winterwell.es.client.query.ESQueryBuilder;
import com.winterwell.utils.MathUtils;
import com.winterwell.utils.TodoException;
import com.winterwell.utils.Utils;
import com.winterwell.utils.containers.ArrayMap;
import com.winterwell.utils.time.Dt;
import com.winterwell.utils.time.TUnit;
import com.winterwell.utils.time.Time;
/**
 * Builder methods for making {@link Aggregation}s
 * @author daniel
 *
 */
public class Aggregations {

	/**
	 * Default to one day interval
	 */
	public static Aggregation dateHistogram(String name, String field) {
		return dateHistogram(name, field, TUnit.DAY.dt, null);
	}
	
	public static Aggregation filtered(String name, ESQueryBuilder filter, Aggregation agg) {
		Aggregation fagg = new Aggregation(name, null, null);
		fagg.map.put("filter", filter.toJson2());
		fagg.subAggregation(agg);
		return fagg;
	}
	
	/**
	 * Wrap an aggregation, making it use random sampling.
	 * The results are scaled to account for the sampling, giving estimates for the unsampled values.
	 * @param name e.g. "sampling"
	 * @param prob (0,1]
	 * @param agg
	 * @return sampling-wrapped agg
	 */
	public static Aggregation random(String name, double prob, Aggregation agg) {
		Utils.check4null(agg);
		return random(name, prob, Collections.singletonList(agg));
	}
	
	
	/**
	 * Wrap several aggregations, making them all use random sampling.
	 * The results are scaled to account for the sampling, giving estimates for the unsampled values.
	 * 
	 * You can set the seed with .put("seed", int) on the returned object to fix the results.
	 * 
	 * See https://www.elastic.co/guide/en/elasticsearch/reference/master/search-aggregations-random-sampler-aggregation.html#random-sampler-top-level-params
	 * 
	 * @param name e.g. "sampling"
	 * @param prob (0,1]
	 * @param agg
	 * @return sampling-wrapped aggs	 * 
	 */
	public static Aggregation random(String name, double prob, Collection<Aggregation> aggs) {
		Utils.check4null(name, aggs);
		assert MathUtils.isProb(prob) && prob > 0;
		assert prob <= 0.5 || prob==1 : prob+" fail. ES prob rules: must be between 0.0 and 0.5 or exactly 1.0";
		Aggregation ragg = new Aggregation(name, "random_sampler", null);
		ragg.put("probability", prob);
		for (Aggregation agg : aggs) {
			ragg.subAggregation(agg);	
		}		
		return ragg;
	}

	/**
	 * https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-bucket-datehistogram-aggregation.html
	 * @param name
	 * @param interval e.g. day / month / hour Warning: Unit intervals (e.g. 1 day) use calendar logic. Otherwise (e.g. 5 minutes) it uses fixed-interval logic.
	 * @param bucketTimeZone optional (defaults to UTC) https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-bucket-datehistogram-aggregation.html#datehistogram-aggregation-time-zone
	 * @return
	 */
	public static Aggregation dateHistogram(String name, String field, Dt interval, String bucketTimeZone) {		
		// if you don’t specify a time zone, UTC is used. <-- OK
		Aggregation agg = new Aggregation(name, "date_histogram", field);
		if (bucketTimeZone != null) {
			agg.put("time_zone", bucketTimeZone);
		}
		if (interval.getValue() == 1.0) { 
			// minute, hours, day, week, month, quarter, year are all supported
			String _interval = interval.getUnit().toString().toLowerCase();
			agg.put("calendar_interval", _interval);	
		} else {
			agg.put("fixed_interval", (interval.getMillisecs()/1000)+"s");
		}		
		return agg;
	}

	/**
	 * ??TODO accuracy and coverage??
	 * Stats on a numeric field
	 * @param name
	 * @param field This MUST be numeric
	 * @return {count,avg,min,max,sum}
	 */
	public static Aggregation stats(String name, String field) {
		return new Aggregation(name, "stats", field);
	}

	/**
	 * https://www.elastic.co/guide/en/elasticsearch/reference/7.9/search-aggregations-metrics-sum-aggregation.html
	 * @param name
	 * @param field This MUST be numeric
	 * @return
	 */
	public static Aggregation sum(String name, String field) {
		return new Aggregation(name, "sum", field);
	}

	/**
	 * TODO weighted average too
	 * 
	https://www.elastic.co/guide/en/elasticsearch/reference/7.9/search-aggregations-metrics-avg-aggregation.html
	*/
	public static Aggregation avg(String name, String field) {
		return new Aggregation(name, "avg", field);
	}
	/**
	 * document count by field=value,
	 * If you want to sum a numerical value from the documents, use this with a stats() subAggregation
	 * @param name Your name for this aggregation
	 * @param field usually a keyword field
	 * @return
	 */
	public static Aggregation terms(String name, String field) {
		return new Aggregation(name, "terms", field);
	}
	
	/**
	 * ??How does this differ from {@link #terms(String, String)}??
	 * @param name
	 * @param field
	 * @return
	 */
	public static Aggregation significantTerms(String name, String field) {
		return new Aggregation(name, "significant_terms", field);
	}

	/**
	 * Can ES output be simplified??
	 * @param aggResult
	 * @return
	 */
	public static Map<String,Object> simplify(Map<String,Object> aggResult) {
//		Map<String, Object> simpler = new ArrayMap();
//		// from {buckets -> {key, doc_count by_time -> sub-agg}} 
//		List<Map> buckets = (List) aggResult.get("buckets");
//		if (buckets==null) {
//			
//		}
//		for (Map<String,Object> bucket : buckets) {
//			String key = (String) bucket.get("key_as_string");
//			Object key = bucket.get("key");
//			// does it have a sub-aggregation in it?
//			boolean subAgg = false;
//			for(Map.Entry me : bucket.entrySet()) {
//				// which is a value that's a map and has buckets in 
//				Object v = me.getValue();
//				if (v instanceof Map && ((Map) v).containsKey("buckets")) {
//					Map vs = simplify((Map)v);
//					simpler.put(""+key, vs);
//					subAgg = true;
//					break; // that's all for this bucket
//				}
//			}
//			if ( ! subAgg) {
//				continue;
//			}
//		}
		// to {key -> sub-key -> stats
		
				
		return aggResult;
	}

	/**
	 * See https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-bucket-daterange-aggregation.html
	 * @param name
	 * @param field
	 * @param times The start/end markers for the buckets. You can start or end the list with null,
	 * to specify an open-ended start/end.
	 * 	The results include the `from` value and excludes the `to` value for each range.
	 * @return
	 */
	public static Aggregation dateRange(String name, String field, List<Time> times) {
		Aggregation agg = new Aggregation(name, "date_range", field);
		List<Map> ranges = new ArrayList();
		// "to": "now-10M/M" <-- interesting format: "< now minus 10 months, rounded down to the start of the month"		
		for(int i=1; i<times.size(); i++) {
			Time prev = times.get(i-1);
			Time time = times.get(i);
			ranges.add(new ArrayMap(
					"from", prev==null? null : prev.getTime(),
					"to", time==null? null : time.getTime()
					));
			prev=time;
		}
		agg.put("ranges", ranges);
		return agg;
	}

	/**
	 * @deprecated For ES v7.10 and below -- before runtime_mappings
	 * @param name
	 * @param source
	 * @return
	 */
	public static Aggregation termsByScript(String name, String source) {
		Aggregation leaf = new Aggregation(name, "terms", null);
		leaf.props.put("script", new ArrayMap(
	          "lang", "painless",
	          "source", source // eg "doc['date'].value.dayOfWeekEnum.value"
	          )); 
		return leaf;
	}

	/**
	 * Approximate (and fast) count of the number of different unique values for a field.
	 * 
	 * https://www.elastic.co/guide/en/elasticsearch/reference/8.6/search-aggregations-metrics-cardinality-aggregation.html
	 * 
	 * other props: precision_threshold (default:3000), missing (default:skip unset)
	 * @param name
	 * @param field Unfortunately you can't use _id (without explicit setup to do so) to count docs. 
	 * @return {value:Number}
	 */
	public static Aggregation cardinality(String name, String field) {
		return new Aggregation(name, "cardinality", field);
	}

	/**
	 * value_count
	 * 
	 * https://www.elastic.co/guide/en/elasticsearch/reference/8.6/search-aggregations-metrics-valuecount-aggregation.html

	 * @return {value:Number}
	 */
	public static Aggregation count(String name, String field) {
		return new Aggregation(name, "value_count", field);
	}
	
	/**
	 * TODO The ES histogram isnt terribly useful for us -- Can we craft something that can e.g.
	 * do "histogram of breakdown by user then sum adview count"?? 
	 * @param name
	 * @param field
	 * @return
	 */
	public static Aggregation histogram(String name, String field) {
		// TODO Auto-generated method stub
		throw new TodoException();
	}	

}
