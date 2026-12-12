import { Panel } from '../components/Panel'
import GoldPanel from '../components/GoldPanel'

export default function Insights() {
  return (
    <div className="space-y-3">
      <div>
        <h1 className="text-lg font-semibold text-slate-100">Insights</h1>
        <p className="text-xs text-slate-500">Daily Gold tables from the batch ETL (Bronze → Silver → Gold) with the data-quality report</p>
      </div>
      <Panel title="Watch time by title, language and city" subtitle="gold/watch_time">
        <GoldPanel initialTable="watch_time" showTabs={false} limit={50} />
      </Panel>
      <Panel title="Quality by CDN node" subtitle="gold/cdn_quality">
        <GoldPanel initialTable="cdn_quality" showTabs={false} limit={50} />
      </Panel>
    </div>
  )
}
