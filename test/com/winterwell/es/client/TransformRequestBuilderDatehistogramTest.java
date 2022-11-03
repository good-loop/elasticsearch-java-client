package com.winterwell.es.client;

import static org.junit.Assert.*;

import java.util.Arrays;
import java.util.Collections;

import org.junit.Before;
import org.junit.Test;

import com.winterwell.es.ESType;
import com.winterwell.es.client.admin.IndicesAdminClient;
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
		
		try {									// Scrub any existing version of the source index
			indicesClient.prepareDelete(SRC).get().check();
		} catch (ESIndexNotFoundException e) { /* Ignore */ }

		try {									// Scrub any existing version of the destination index
			indicesClient.prepareDelete(DEST).get().check();
		} catch (ESIndexNotFoundException e) { /* Ignore */ }
		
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

	@Test
	public void oneHour() {
		try {

			ESHttpClient esc = Dep.get(ESHttpClient.class);
	
			Time baseTs = new Time("2022-11-01T12:00:00Z");		// Midday UTC on the nose
			
			// Under the hood ES stores dates as ms since the epoch in UTC so our quanta is 1ms
			
			esc.prepareBulk()									// Insert rows into source index
			.add(esc.prepareIndex(SRC, "id1").setBodyMap(new ArrayMap<String, Object>(
					P_TIME, baseTs, P_AGG, 1, P_COUNT, 1)))
			.add(esc.prepareIndex(SRC, "id2").setBodyMap(new ArrayMap<String, Object>(
					P_TIME, baseTs.plus(1, TUnit.MILLISECOND), P_AGG, 10, P_COUNT, 1)))
			.add(esc.prepareIndex(SRC, "id3").setBodyMap(new ArrayMap<String, Object>(
					P_TIME, baseTs.plus(HOUR_MS - 1, TUnit.MILLISECOND), P_AGG, 100, P_COUNT, 1)))
			.add(esc.prepareIndex(SRC, "id4").setBodyMap(new ArrayMap<String, Object>(
					P_TIME, baseTs.plus(HOUR_MS, TUnit.MILLISECOND), P_AGG, 1000,  P_COUNT, 1)))
			.add(esc.prepareIndex(SRC, "id5").setBodyMap(new ArrayMap<String, Object>(
					P_TIME, baseTs.plus(HOUR_MS + 1, TUnit.MILLISECOND), P_AGG, 10000, P_COUNT, 1)))
			.add(esc.prepareIndex(SRC, "id6").setBodyMap(new ArrayMap<String, Object>(
					P_TIME, baseTs.plus(2*HOUR_MS - 1, TUnit.MILLISECOND), P_AGG, 100000, P_COUNT, 1)))
			.add(esc.prepareIndex(SRC, "id7").setBodyMap(new ArrayMap<String, Object>(
					P_TIME, baseTs.plus(2*HOUR_MS, TUnit.MILLISECOND), P_AGG, 1000000, P_COUNT, 1)))
			.get().check();
			
			esc.transform().prepareTransform(JOB_ID)			// Create the transform
			.setBody(SRC, DEST, Arrays.asList(P_AGG), Collections.emptyList(), "1h")
			.get().check();
																// Start the transform
			esc.transform().prepareTransformStart(JOB_ID).get().check();
			
			// TODO read and check results once they appear
			
			// TODO stop/delete the transform
			
		} catch (Throwable t) {		// TODO remove this in due course
			t.printStackTrace();
			throw t;
		}
	}
}
