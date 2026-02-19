# Copyright (c) 2023, Gurukrupa Export and contributors
# Scheduled job for biometric attendance import / device sync.
# Runs off-peak; processes in batches with commit per batch and per-batch error logging.

from __future__ import unicode_literals

import frappe
from frappe.utils import cint, get_datetime
from datetime import datetime, timedelta
import requests

# Process 50-100 records per batch; commit after each batch.
BATCH_SIZE = 75


def run_biometric_attendance_sync():
	"""
	Entry point for scheduler: enqueue the sync to run in background (off-peak).
	Call this from hooks scheduler_events (e.g. cron at 2 AM).
	"""
	frappe.enqueue(
		"gurukrupa_biometric.gurukrupa_biometric.jobs.sync_biometric_attendance_batched",
		queue="long",
		timeout=3600,
		now=frappe.flags.in_test,
	)


def sync_biometric_attendance_batched():
	"""
	Fetch biometric logs from API and process in batches.
	- Process 50-100 records per batch (BATCH_SIZE).
	- Commit after each batch (multi-transaction).
	- Skip invalid or zero-impact records.
	- Minimal lock on Employee / Company (bulk read once, then only inserts on Employee Checkin).
	- Log errors per batch.
	"""
	settings = frappe.get_cached_doc("Biometric Settings", "Biometric Settings")
	from_date, to_date, checkin_from_date, checkin_to_date = _get_date_range(settings)

	# Single read for existing checkins in range (minimal lock, one query)
	existing_checkin_keys = set(
		f"{r['employee']}/{r['time']}"
		for r in frappe.db.sql(
			"""
			SELECT employee, time FROM `tabEmployee Checkin`
			WHERE DATE(time) BETWEEN %(from_date)s AND %(to_date)s
			""",
			{"from_date": checkin_from_date, "to_date": checkin_to_date},
			as_dict=1,
		)
	)

	# Fetch raw logs from device API
	url, headers = _api_request_params(settings, from_date, to_date)
	raw_logs = _fetch_raw_logs(url, headers)
	if not raw_logs:
		return

	# Resolve all device_ids to employee names in one query (minimal Employee table access)
	device_ids = list({log.get("userid") for log in raw_logs if log.get("userid")})
	employee_cache = _get_employee_cache(device_ids)

	# Filter to valid logs and skip zero-impact (duplicate, threshold, no employee)
	time_threshold = frappe.db.get_value(
		"Biometric Settings", "Biometric Settings", "time_threshold"
	) or 0

	batches = [
		raw_logs[i : i + BATCH_SIZE]
		for i in range(0, len(raw_logs), BATCH_SIZE)
	]

	for batch_idx, batch in enumerate(batches):
		batch_errors = []
		inserted = 0
		try:
			for log in batch:
				userid = log.get("userid")
				if not userid:
					continue
				employee_name = employee_cache.get(userid)
				if not employee_name:
					continue  # Skip invalid: no active employee

				# Skip if duplicate (zero-impact)
				try:
					parsed = datetime.strptime(
						log.get("edatetime_e") or "", "%d/%m/%Y %H:%M"
					)
				except (ValueError, TypeError):
					batch_errors.append(
						"Invalid datetime for userid={}: {}".format(
							userid, log.get("edatetime_e")
						)
					)
					continue
				log_date_str = parsed.strftime("%Y-%m-%d %H:%M")
				key = f"{employee_name}/{log_date_str}"
				if key in existing_checkin_keys:
					continue  # Zero-impact: already exists

				# Time threshold check (uses Employee Checkin only, not Employee table)
				if _should_skip_time_threshold(
					log, employee_name, checkin_from_date, checkin_to_date, time_threshold
				):
					continue

				# Determine log_type (IN/OUT) and insert
				try:
					log_type, serial_number, unique_id = _resolve_log_type_and_meta(
						employee_name, log_date_str, log
					)
				except Exception as e:
					batch_errors.append(
						"userid={} time={}: {}".format(userid, log_date_str, str(e))
					)
					continue

				try:
					doc = frappe.get_doc(
						{
							"doctype": "Employee Checkin",
							"employee": employee_name,
							"time": log_date_str,
							"device_id": serial_number or "",
							"source": "Biometric",
							"log_type": log_type,
							"custom_unique_id": unique_id,
						}
					)
					doc.insert(ignore_permissions=True)
					inserted += 1
					existing_checkin_keys.add(key)
				except Exception as e:
					batch_errors.append(
                        f"Insert failed userid={userid} time={log_date_str}: {str(e)}"
                    )

			frappe.db.commit()
		except Exception as e:
			frappe.db.rollback()
			batch_errors.append(f"Batch transaction failed: {str(e)}")
			frappe.log_error(
				frappe.get_traceback(),
				"Biometric Sync Batch Error (batch {})".format(batch_idx + 1),
			)

		if batch_errors:
			frappe.log_error(
				"\n".join(batch_errors),
				"Biometric Sync Batch {} (inserted {}): errors".format(
					batch_idx + 1, inserted
				),
			)


def _get_date_range(settings):
	"""Return (formatted_from, formatted_to, checkin_from_date, checkin_to_date)."""
	today = datetime.now().date()
	if cint(settings.manual):
		from_date = settings.from_date
		to_date = settings.to_date
	else:
		from_date = today - timedelta(days=cint(settings.day_threshold) or 1)
		to_date = today
	# Ensure date for strftime (Frappe may return date or string)
	if hasattr(from_date, "strftime"):
		pass
	else:
		from_date = get_datetime(from_date).date() if from_date else today
	if hasattr(to_date, "strftime"):
		pass
	else:
		to_date = get_datetime(to_date).date() if to_date else today
	formatted_from = from_date.strftime("%d%m%Y")
	formatted_to = to_date.strftime("%d%m%Y")
	checkin_from = from_date.strftime("%Y-%m-%d")
	checkin_to = to_date.strftime("%Y-%m-%d")
	return formatted_from, formatted_to, checkin_from, checkin_to


def _api_request_params(settings, from_date, to_date):
	api_url = (settings.biometric_api or "").strip()
	url = f"{api_url};date-range={from_date}-{to_date}"
	headers = {
		"Authorization": settings.biometric_api_key or "",
		"Cookie": "ASP.NET_SessionId=4t2hfqzatrgd4akbdje2xjr4",
	}
	return url, headers


def _fetch_raw_logs(url, headers):
	"""Fetch event-ta from API. Returns list of log dicts or empty list on error."""
	try:
		response = requests.get(url, headers=headers, timeout=60)
		if response.status_code != 200:
			frappe.log_error(
				"Response code: {}. URL: {}".format(response.status_code, url),
				"Biometric Sync API Error",
			)
			return []
		data = response.json()
		return data.get("event-ta") or []
	except requests.exceptions.RequestException as e:
		frappe.log_error(frappe.get_traceback(), "Biometric Sync Request Error: %s" % e)
		return []
	except (ValueError, KeyError) as e:
		frappe.log_error(
			frappe.get_traceback(), "Biometric Sync JSON Error: %s" % e
		)
		return []


def _get_employee_cache(device_ids):
	"""
	Single query: map attendance_device_id -> employee name for Active employees.
	Minimizes lock on Employee table.
	"""
	if not device_ids:
		return {}
	rows = frappe.db.sql(
		"""
		SELECT attendance_device_id, name
		FROM `tabEmployee`
		WHERE status = 'Active' AND attendance_device_id IN %(ids)s
		""",
		{"ids": device_ids},
		as_dict=0,
	)
	return {r[0]: r[1] for r in rows if r[0]}


def _should_skip_time_threshold(
	log, employee_name, checkin_from_date, checkin_to_date, time_threshold
):
	"""True if this punch is within time_threshold of last punch (skip)."""
	if not time_threshold:
		return False
	try:
		last = frappe.db.sql(
			"""
			SELECT time FROM `tabEmployee Checkin`
			WHERE employee = %(emp)s
			  AND DATE(time) BETWEEN %(from_date)s AND %(to_date)s
			ORDER BY time DESC LIMIT 1
			""",
			{
				"emp": employee_name,
				"from_date": checkin_from_date,
				"to_date": checkin_to_date,
			},
			as_dict=1,
		)
		if not last:
			return False
		date_object = datetime.strptime(
			log.get("edatetime_e") or "", "%d/%m/%Y %H:%M"
		)
		diff = date_object - last[0]["time"]
		return diff.total_seconds() <= float(time_threshold)
	except Exception:
		return True  # Skip on parse/query error


def _resolve_log_type_and_meta(employee_name, log_date_str, log):
	"""Return (log_type, device_id, unique_id). Uses shift if available."""
	from hrms.hr.doctype.shift_assignment.shift_assignment import (
		get_employee_shift_timings,
	)

	serial_number = log.get("device_name") or ""
	unique_id = log.get("indexno")

	try:
		shift_det = get_employee_shift_timings(
			employee_name, get_datetime(log_date_str), True
		)[1]
		if shift_det and get_datetime(log_date_str) > shift_det.actual_start and get_datetime(log_date_str) < shift_det.actual_end:
			day = log_date_str.split(" ")[0]
			log_detail = frappe.db.sql(
				"""
				SELECT log_type FROM `tabEmployee Checkin`
				WHERE employee = %(emp)s AND DATE(time) = %(day)s
				""",
				{"emp": employee_name, "day": day},
				as_dict=1,
			)
			if not log_detail:
				log_type = "IN"
			else:
				prev = frappe.db.sql(
					"""
					SELECT log_type FROM `tabEmployee Checkin`
					WHERE employee = %(emp)s AND time < %(t)s
					ORDER BY time DESC LIMIT 1
					""",
					{"emp": employee_name, "t": log_date_str},
					as_dict=1,
				)
				if not prev:
					log_type = "IN"
				else:
					log_type = "OUT" if prev[0]["log_type"] == "IN" else "IN"
		else:
			log_type = "IN"
	except Exception:
		log_type = "IN"

	return log_type, serial_number, unique_id
