# Copyright (c) 2019, Frappe Technologies Pvt. Ltd.
# License: MIT

import frappe
import requests
from frappe import _
from datetime import datetime, timedelta
from itertools import groupby
from hrms.hr.doctype.shift_assignment.shift_assignment import get_employee_shift_timings
from frappe.utils import get_datetime


# 🔹 MAIN BIOMETRIC FETCH FUNCTION


@frappe.whitelist()
def fetch_and_save_biometric_data():
	"""
	Fetch biometric logs from API and create Employee Checkin records.
	Optimized to reduce API trigger time and DB load.
	"""

	settings = frappe.db.get_value(
		"Biometric Settings",
		"Biometric Settings",
		[
			"manual", "from_date", "to_date",
			"day_threshold", "biometric_api", "biometric_api_key"
		],
		as_dict=True
	)

	today = datetime.now().date()

	
	# 🔹 Date range calculation
	
	if int(settings.manual):
		from_date = frappe.utils.formatdate(settings.from_date, "ddMMyyyy")
		to_date = frappe.utils.formatdate(settings.to_date, "ddMMyyyy")
	else:
		old_date = today - timedelta(days=int(settings.day_threshold))
		from_date = old_date.strftime("%d%m%Y")
		to_date = today.strftime("%d%m%Y")

	url = f"{settings.biometric_api};date-range={from_date}-{to_date}"

	headers = {
		"Authorization": settings.biometric_api_key
	}

	try:
		response = requests.get(url, headers=headers, timeout=60)

		if response.status_code != 200:
			frappe.log_error(
				f"Biometric API Error: {response.status_code}",
				"Biometric API"
			)
			return

		data = response.json().get("event-ta", [])

		for log in data:

			
			# 🔹 Skip rapid duplicate punches
			
			if validate_time_threshold(log):
				continue

			employee_code = log.get("userid")
			unique_id = log.get("indexno")

			employee = frappe.db.get_value(
				"Employee",
				{"attendance_device_id": employee_code, "status": "Active"},
				"name"
			)
			if not employee:
				continue

			log_dt = datetime.strptime(log["edatetime_e"], "%d/%m/%Y %H:%M")
			log_time = log_dt.strftime("%Y-%m-%d %H:%M")

			
			# 🔹 DB-level duplicate check (FAST)
			
			if frappe.db.exists(
				"Employee Checkin",
				{"employee": employee, "time": log_time}
			):
				continue

			
			# 🔹 Determine IN / OUT
			
			log_type = "IN"
			try:
				shift = get_employee_shift_timings(
					employee, get_datetime(log_time), True
				)[1]

				if shift.actual_start <= get_datetime(log_time) <= shift.actual_end:
					last_log = frappe.db.get_value(
						"Employee Checkin",
						{"employee": employee, "time": ("<", log_time)},
						"log_type",
						order_by="time desc"
					)
					if last_log == "IN":
						log_type = "OUT"
			except Exception:
				pass

			
			# 🔹 Insert Employee Checkin
			
			doc = frappe.get_doc({
				"doctype": "Employee Checkin",
				"employee": employee,
				"time": log_time,
				"device_id": log.get("device_name"),
				"source": "Biometric",
				"log_type": log_type,
				"custom_unique_id": unique_id
			})
			doc.insert(ignore_permissions=True)

		frappe.db.commit()

	except Exception:
		frappe.log_error(frappe.get_traceback(), "Biometric Sync Error")



# 🔹 TIME THRESHOLD VALIDATION


def validate_time_threshold(log):
	"""
	Prevents multiple punches within short time window.
	"""

	time_threshold = frappe.db.get_value(
		"Biometric Settings",
		"Biometric Settings",
		"time_threshold"
	)

	employee = frappe.db.get_value(
		"Employee",
		{"attendance_device_id": log["userid"]},
		"name"
	)
	if not employee:
		return True

	last_punch = frappe.db.get_value(
		"Employee Checkin",
		{"employee": employee},
		"time",
		order_by="time desc"
	)

	if last_punch:
		log_time = datetime.strptime(log["edatetime_e"], "%d/%m/%Y %H:%M")
		diff = log_time - last_punch
		if diff.total_seconds() <= float(time_threshold):
			return True

	return False



# 🔹 VALIDATION UTILITY (ADMIN CHECK)


@frappe.whitelist()
def validate_data():
	"""
	Used to find missing biometric punches manually.
	Not used in scheduler.
	"""

	checkins = frappe.get_all(
		"Employee Checkin",
		fields=["employee", "time"]
	)
	existing = {f"{c.employee}/{c.time}" for c in checkins}

	aws_api = frappe.db.get_value(
		"Biometric Settings",
		"Biometric Settings",
		"aws_api"
	)

	response = requests.get(f"http://{aws_api}", timeout=60)
	data_list = response.json()

	for log in data_list:
		employee = frappe.db.get_value(
			"Employee",
			{"attendance_device_id": log["punch_id"]},
			"name"
		)
		if not employee:
			continue

		dt = datetime.strptime(
			log["log_time"],
			"%a, %d %b %Y %H:%M:%S GMT"
		)

		key = f"{employee}/{dt.strftime('%Y-%m-%d %H:%M')}"
		if key not in existing:
			frappe.log_error(f"Missing punch: {key}")



# 🔹 ATTENDANCE RESET LOGIC

@frappe.whitelist()
def set_skip_attendance_check():
	"""
	Resets attendance & skip flags safely.
	"""

	settings = frappe.db.get_value(
		"Biometric Settings",
		"Biometric Settings",
		["manual", "from_date", "to_date", "day_threshold"],
		as_dict=True
	)

	today = datetime.now().date()

	if int(settings.manual):
		from_date = settings.from_date
		to_date = settings.to_date
	else:
		from_date = today - timedelta(days=int(settings.day_threshold))
		to_date = today

	logs = get_employee_checkins(from_date, to_date)

	for log in logs:
		attendance = get_marked_attendance_dates_between(
			log.employee, log.time.date()
		)

		if attendance:
			frappe.db.set_value("Attendance", attendance, "docstatus", 2)

		frappe.db.set_value("Employee Checkin", log.name, {
			"skip_auto_attendance": 0,
			"attendance": ""
		})

	frappe.db.commit()


def get_employee_checkins(from_date, to_date):
	return frappe.get_all(
		"Employee Checkin",
		fields=["name", "employee", "log_type", "time"],
		filters={
			"skip_auto_attendance": 1,
			"attendance": ["is", "not set"],
			"time": ("between", [from_date, to_date]),
		},
		order_by="employee,time"
	)


def get_marked_attendance_dates_between(employee, date):
	return frappe.db.get_value(
		"Attendance",
		{"employee": employee, "attendance_date": date, "docstatus": ("<", 2)},
		"name"
	)
