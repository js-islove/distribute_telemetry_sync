export interface DeviceSummary {
  device_id: string;
  latest_seq_num: number;
  latest_timestamp: string | null;
  temperature: number | null;
  battery_pct: number | null;
  status: string | null;
  accepted_count: number;
  duplicate_count: number;
  conflict_count: number;
  invalid_count: number;
  pending_count: number;
  last_sync_at: string | null;
}

export interface DashboardSummary {
  totals: {
    devices: number;
    accepted: number;
    duplicates: number;
    conflicts: number;
    invalid: number;
    pending: number;
  };
  devices: DeviceSummary[];
}

export interface ConflictRecord {
  id: number;
  device_id: string;
  seq_num: number;
  incoming_payload: Record<string, unknown>;
  existing_hash: string;
  incoming_hash: string;
  detected_at: string;
}

export interface ConflictsResponse {
  count: number;
  conflicts: ConflictRecord[];
}