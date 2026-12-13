import { Panel } from '../components/Panel'
import GoldPanel from '../components/GoldPanel'

export default function Insights() {
  return (
    <div className="space-y-4">
      <div className="max-w-2xl">
        <h1 className="font-display text-3xl font-semibold text-white sm:text-4xl">Daily reports</h1>
        <p className="mt-2 text-[15px] leading-relaxed text-dim">
          Every night a batch job cleans the raw viewing events and builds summary tables. Each report is checked for data quality before it is published. The tables are stored in Parquet format in the lake and can be queried with DuckDB. The reports are available for the last 30 days.
        </p>
      </div>
      <Panel
        title="Watch time by title, language and city"
        subtitle="Which titles people spent the most time on, and where."
        help="Gold table gold/watch_time, built by the batch ETL (Bronze, Silver, Gold) and read from the Parquet lake with DuckDB."
      >
        <GoldPanel initialTable="watch_time" showTabs={false} limit={50} />
      </Panel>
      <Panel
        title="Quality by server"
        subtitle="How smooth each CDN server was over the whole day."
        help="Gold table gold/cdn_quality: heartbeats, buffering share, average bitrate, worst stalls and minutes spent in alert for each server and city."
      >
        <GoldPanel initialTable="cdn_quality" showTabs={false} limit={50} />
      </Panel>
    </div>
  )
}
