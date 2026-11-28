CREATE TABLE IF NOT EXISTS machine_state (
  machine_id uuid PRIMARY KEY,
  meters_printed numeric(14,3) NOT NULL DEFAULT 0,
  meters_synced numeric(14,3) NOT NULL DEFAULT 0,
  meters_queued numeric(14,3) NOT NULL DEFAULT 0,
  profiles_printed integer NOT NULL DEFAULT 0,
  status text NOT NULL DEFAULT 'stopped' CHECK (status IN ('stopped','printing','paused','blocked')),
  project_name text,
  project_file_name text,
  profile_model text CHECK (profile_model IN ('1.5','1.6','1.8')),
  profile_length_m numeric(10,3) NOT NULL DEFAULT 3,
  target_meters numeric(14,3) NOT NULL DEFAULT 0,
  project_meters numeric(14,3) NOT NULL DEFAULT 0,
  speed_m_per_min numeric(10,3) NOT NULL DEFAULT 6,
  stop_reason text,
  last_sync_at timestamptz,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS meter_sync_queue (
  id uuid PRIMARY KEY,
  machine_id uuid NOT NULL REFERENCES machine_state(machine_id),
  meters numeric(14,3) NOT NULL CHECK (meters > 0),
  status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','synced')),
  attempts integer NOT NULL DEFAULT 0,
  last_error text,
  created_at timestamptz NOT NULL DEFAULT now(),
  synced_at timestamptz
);
CREATE INDEX IF NOT EXISTS meter_sync_queue_pending_idx ON meter_sync_queue(machine_id, status, created_at);
ALTER TABLE machine_state ADD COLUMN IF NOT EXISTS integration_print_id uuid;
