package com.winterwell.es.client;

import static org.junit.Assert.*;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import com.winterwell.es.ESType;
import com.winterwell.es.client.admin.IndicesAdminClient;
import com.winterwell.es.client.query.ESQueryBuilders;
import com.winterwell.es.client.sort.Sort;
import com.winterwell.es.fail.ESIndexNotFoundException;
import com.winterwell.utils.Dep;
import com.winterwell.utils.containers.ArrayMap;
import com.winterwell.utils.time.TUnit;
import com.winterwell.utils.time.Time;

/**
 * Explore timestamp semantics of transform requests over Datehistograms
 * 
 * @author geoff
 *
 */
public class TransformRequestBuilderDatehistogramTest
{
	private static final String SRC = "test.trans-date-hist.src";
	private static final String DEST = "test.trans-date-hist.dest";
	
	private static final String JOB_ID = "test_trans-date-hist_job";
	
	private static final String P_TIME = "time";
	private static final String P_AGG = "agg";
	private static final String P_COUNT = "count";	
	
	@Before
	public void setup()
	{
		Dep.setIfAbsent(ESConfig.class, new ESConfig());
		if ( ! Dep.has(ESHttpClient.class)) Dep.setSupplier(ESHttpClient.class, false, ESHttpClient::new);
		IndicesAdminClient indicesClient = Dep.get(ESHttpClient.class).admin().indices();
		
		tidyUp();
												// Create the source
		indicesClient.prepareCreate(SRC).get().check();
		
		indicesClient.preparePutMapping(SRC)	// Create the source property map
				.setMapping(new ESType()
						.property(P_TIME, new ESType().date())
						.property(P_AGG, new ESType().LONG())
						.property(P_COUNT, new ESType(double.class))
				).get().check();
	}
	
	private static final int HOUR_MS = 1000*60*60;

	@SuppressWarnings({ "unchecked", "rawtypes" })
	@Test(timeout = 2000)
	public void oneHour() throws InterruptedException {
		ESHttpClient esClient = Dep.get(ESHttpClient.class);

		Time baseTs = new Time("2022-11-01T12:00:00Z");		// Midday UTC on the nose
		
		// Under the hood ES stores dates as ms since the epoch in UTC so our quanta is 1ms
		
		esClient.prepareBulk()									// Insert rows into source index
		.add(esClient.prepareIndex(SRC, "id1").setBodyMap(new ArrayMap<String, Object>(
				P_TIME, baseTs, P_AGG, 1, P_COUNT, 1)))
		.add(esClient.prepareIndex(SRC, "id2").setBodyMap(new ArrayMap<String, Object>(
				P_TIME, baseTs.plus(1, TUnit.MILLISECOND), P_AGG, 10, P_COUNT, 1)))
		.add(esClient.prepareIndex(SRC, "id3").setBodyMap(new ArrayMap<String, Object>(
				P_TIME, baseTs.plus(HOUR_MS - 1, TUnit.MILLISECOND), P_AGG, 100, P_COUNT, 1)))
		.add(esClient.prepareIndex(SRC, "id4").setBodyMap(new ArrayMap<String, Object>(
				P_TIME, baseTs.plus(HOUR_MS, TUnit.MILLISECOND), P_AGG, 1000,  P_COUNT, 1)))
		.add(esClient.prepareIndex(SRC, "id5").setBodyMap(new ArrayMap<String, Object>(
				P_TIME, baseTs.plus(HOUR_MS + 1, TUnit.MILLISECOND), P_AGG, 10000, P_COUNT, 1)))
		.add(esClient.prepareIndex(SRC, "id6").setBodyMap(new ArrayMap<String, Object>(
				P_TIME, baseTs.plus(2*HOUR_MS - 1, TUnit.MILLISECOND), P_AGG, 100000, P_COUNT, 1)))
		.add(esClient.prepareIndex(SRC, "id7").setBodyMap(new ArrayMap<String, Object>(
				P_TIME, baseTs.plus(2*HOUR_MS, TUnit.MILLISECOND), P_AGG, 1000000, P_COUNT, 1)))
		.get().check();
		
		Thread.sleep(1000);									// ES != consistent ...
		
		esClient.transform().prepareTransform(JOB_ID)		// Create the transform
		.setBody(SRC, DEST, Arrays.asList(P_AGG), Collections.emptyList(), "1h")
		.setQuery(ESQueryBuilders.dateRangeQuery("time", baseTs, baseTs.plus(2*HOUR_MS, TUnit.MILLISECOND)))
		.setDebug(true)
		.get().check();
															// Start the transform
		esClient.transform().prepareTransformStart(JOB_ID).get().check();
		
		boolean finished = false;							// Wait until it has run
		do {	// TODO a real TransformResponse to wrap this horror
			IESResponse resp = esClient.transform().prepareTransformStats(JOB_ID).get();
			Map<String,Object> json = resp.getParsedJson();
			List<Map<String,Object>> json2 = (List<Map<String,Object>>)json.get("transforms");
			Map<String,Object> json3 = json2.get(0);
			Map<String,Double> stats = (Map<String, Double>)json3.get("stats");
			if (stats.get("documents_processed")==7) {
				finished=true;
			} else {
				Thread.sleep(100);
			}
		} while (!finished);
															// Check values as expected
		SearchResponse resp = esClient.prepareSearch(DEST).addSort(Sort.fieldSort("time")).get();
		Assert.assertEquals("3 rows expected", 3, resp.getTotal());
		Map first = (Map) resp.getHits().get(0).get("_source");
		Assert.assertEquals("First bucket is midday", "2022-11-01T12:00:00.000Z", first.get("time"));
		Assert.assertEquals("First bucket has count 3", 3.0, first.get("count"));
		Assert.assertEquals("First bucket has agg 111", 111.0, first.get("agg"));
		Map second = (Map) resp.getHits().get(1).get("_source");
		Assert.assertEquals("Second bucket is 1300", "2022-11-01T13:00:00.000Z", second.get("time"));
		Assert.assertEquals("Second bucket has count 3", 3.0, second.get("count"));
		Assert.assertEquals("Second bucket has agg 111000", 111000.0, second.get("agg"));
		Map third = (Map) resp.getHits().get(2).get("_source");
		Assert.assertEquals("Third bucket is 1400", "2022-11-01T14:00:00.000Z", third.get("time"));
		Assert.assertEquals("Third bucket has count 1", 1.0, third.get("count"));
		Assert.assertEquals("Third bucket has agg 1000000", 1000000.0, third.get("agg"));
		
		tidyUp();
	}
	
	private void tidyUp() {
		ESHttpClient esClient = Dep.get(ESHttpClient.class);
		IndicesAdminClient indicesClient = esClient.admin().indices();
		
		indicesClient.prepareDelete(SRC).get();			// Delete but ignore errors
		indicesClient.prepareDelete(DEST).get();
		esClient.prepareTransformDelete(JOB_ID).get();
	}
}
