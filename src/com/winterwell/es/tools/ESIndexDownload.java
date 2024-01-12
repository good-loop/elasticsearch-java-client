package com.winterwell.es.tools;

import java.io.BufferedWriter;
import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.Map;

import org.eclipse.jetty.util.ajax.JSON;
import org.junit.Test;

import com.winterwell.datalog.DataLogEvent;
import com.winterwell.es.client.ESConfig;
import com.winterwell.es.client.ESHttpClient;
import com.winterwell.es.client.SearchRequest;
import com.winterwell.es.client.SearchResponse;
import com.winterwell.es.client.sort.Sort;
import com.winterwell.gson.Gson;
import com.winterwell.gson.GsonBuilder;
import com.winterwell.utils.Dep;
import com.winterwell.utils.Utils;
import com.winterwell.utils.io.ConfigFactory;
import com.winterwell.utils.io.FileUtils;
import com.winterwell.utils.log.Log;
import com.winterwell.utils.time.Dt;
import com.winterwell.utils.time.TUnit;
import com.winterwell.utils.web.WebUtils2;

/**
 * Usage: run with the name of the index, and it will make {index}.hits.json
 * @author daniel
 *
 */
public class ESIndexDownload {

	private static final int BATCH_SIZE = 10000;
	private static final String LOGTAG = "ESDownload";
	private static File output;

	public static void main(String[] args) {
		ConfigFactory cf = ConfigFactory.get();
		cf.setArgs(args);
		ESIndexDownload dt = new ESIndexDownload();
		assert args.length == 1;
		index = args[0];
		output = new File(index+".hits.json");
		dt.init();
		dt.doMain();
	}

	static String index;
	
	protected void init() {
		GsonBuilder gb = new GsonBuilder().setClassProperty(null);
		Gson g = gb.create();
		Dep.set(Gson.class, g);

		ESConfig esc = ConfigFactory.get().getConfig(ESConfig.class); 
	}
	
	protected void doMain() {
		try {
		ESHttpClient esc = new ESHttpClient();		
		esc.debug = true;
		Dt keep_alive = new Dt(10,TUnit.MINUTE);
		
		BufferedWriter w = FileUtils.getWriter(output);
		w.write("[\n");
		String pit = esc.getPointInTime(index, keep_alive);
		List searchAfter = null;
		int cnt = 0;
		while(true) {
			String oldPaging = pit+WebUtils2.stringify(searchAfter);
			SearchRequest searchReq = esc.prepareSearch(index);
			searchReq.setSort(Sort._SHARD_DOC);
			searchReq.setTrackTotalHits(false);
			searchReq.setPointInTime(pit, keep_alive); // is this wanted??
			searchReq.setSize(BATCH_SIZE);
			searchReq.setSearchAfter(searchAfter);
			searchReq.setDebug(true);

			SearchResponse searchResults = searchReq.get();
			List<Map> events = searchResults.getHits();

			if (events.isEmpty()) {
//				Log.i(LOGTAG, "No events = all done "+cnt+" "+period);
				break; // all done
			}
			pit = searchResults.getPointInTime();
			searchAfter = searchResults.getSearchAfter();

			Log.i(LOGTAG, "Got a page of events: "+events.size()+" total: "+cnt);
			for (Map hit : events) {
				// NB: No skip if co2 is done already, as this code puts saved events into a different index

				// ...call emissions.
				// The flow is:
//					 * CE -> CarbonActor: add emissions <br>
//					 * CarbonActor -> SaveEmissionsActor: save to ES
//					 * 
//					 *  Stopping:
//					 *  CE -> CarbonActor: done <br>
//					 *  CarbonActor -> SaveEmissionsActor: process last batch
//					 *  CarbonActor -> SaveEmissionsActor: done
//					 *  CE polls SaveEmissionsActor for done flag
				String id = (String) hit.get("_id");
				Map jobj = (Map) hit.get("_source");
				w.write(WebUtils2.stringify(hit)+",\n\n");
				cnt++;
			}
			String newPaging = pit+WebUtils2.stringify(searchAfter);
			if (oldPaging.equals(newPaging)) {
				Log.w(new IllegalStateException("No paging update?! "+oldPaging));
				break;
			}
		}
		w.write("\n\n]");
		w.close();
		Log.i(LOGTAG, "Wrote: "+cnt+" to "+output);
		} catch(IOException ex) {
			throw Utils.runtime(ex);
		}
	}
	
}
