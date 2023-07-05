package com.winterwell.es.client;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.BeforeClass;
import org.junit.Test;

import com.winterwell.es.ESTest;
import com.winterwell.es.UtilsForESTests;
import com.winterwell.es.client.agg.Aggregation;
import com.winterwell.es.client.agg.AggregationResults;
import com.winterwell.es.client.agg.Aggregations;
import com.winterwell.gson.FlexiGson;
import com.winterwell.utils.Dep;
import com.winterwell.utils.MathUtils;
import com.winterwell.utils.Printer;
import com.winterwell.utils.containers.ArrayMap;
import com.winterwell.utils.web.SimpleJson;

/**
 * @author daniel
 *
 */
public class AggregationsTest extends ESTest  {

	@BeforeClass
	public static void beforeClassInit() {
		BulkRequestBuilderTest brbt = new BulkRequestBuilderTest();
		List<String> ids = brbt.testBulkIndexMany2();
	}
	
	@Test
	public void testCardinality() {
		ESHttpClient es = new ESHttpClient();
		SearchRequest s = es.prepareSearch(BulkRequestBuilderTest.INDEX);
		s.setDebug(true);
		Aggregation agg = Aggregations.cardinality("approx", "name.keyword");
		s.addAggregation(agg);
		SearchResponse sr = (SearchResponse) s.get().check();
		AggregationResults ar = sr.getAggregationResults("approx");
		Printer.out(sr);
		Printer.out(ar);
		Number v = (Number) ar.getField("value");
		assert v.doubleValue() > 10 : ar;
	}

	
	@Test
	public void testRandom_Count() {
		ESHttpClient es = new ESHttpClient();
		SearchRequest s = es.prepareSearch(BulkRequestBuilderTest.INDEX);
		s.setDebug(true);
		Aggregation n = Aggregations.count("n", "name.keyword");
		Aggregation agg = Aggregations.random("rando", 0.35, n);
		s.addAggregation(agg);
		s.addAggregation(n);
		SearchResponse sr = (SearchResponse) s.get().check();
		AggregationResults ar = sr.getAggregationResults("rando");
		AggregationResults arn = sr.getAggregationResults("n");
		Printer.out(sr);
		Printer.out(ar);
		Number v = (Number) arn.getField("value");
		Number approxv = SimpleJson.get(ar.map(), "n", "value");
		assert MathUtils.approx(v.doubleValue(), approxv.doubleValue());
		assert approxv.doubleValue() > 50 : ar;
	}
	
	@Test
	public void testSort() {
		ESHttpClient es = new ESHttpClient();
		
		{ // create docs
			Dep.setIfAbsent(FlexiGson.class, new FlexiGson());
			UtilsForESTests.init();
			ESHttpClient esc = getESJC();		
			
			List<String> ids = new ArrayList();
			BulkRequest bulk = esc.prepareBulk();
			for(int i=0; i<100; i++) {
				IndexRequest pi = esc.prepareIndex(INDEX, "simple", "s_"+i);			
				pi.setBodyMap(new ArrayMap("k", ""+i, "name", "name"+i));
				bulk.add(pi);
				ids.add("s_"+i);
			}		
			bulk.setRefresh(KRefresh.WAIT_FOR);
			bulk.setDebug(true);
			BulkResponse br = bulk.get();
			assert ! br.hasErrors() : br.getError();
			
			Map<String, Object> got = esc.get(INDEX, "simple", "s_22");
			System.out.println(got);
			return ids;
		}
		
		
		SearchRequest s = es.prepareSearch(BulkRequestBuilderTest.INDEX);
		s.setDebug(true);
		Aggregation n = Aggregations.count("n", "name.keyword");
		Aggregation agg = Aggregations.random("rando", 0.35, n);
		s.addAggregation(agg);
		s.addAggregation(n);
		SearchResponse sr = (SearchResponse) s.get().check();
		AggregationResults ar = sr.getAggregationResults("rando");
		AggregationResults arn = sr.getAggregationResults("n");
		Printer.out(sr);
		Printer.out(ar);
		Number v = (Number) arn.getField("value");
		Number approxv = SimpleJson.get(ar.map(), "n", "value");
		assert MathUtils.approx(v.doubleValue(), approxv.doubleValue());
		assert approxv.doubleValue() > 50 : ar;
	}

}
