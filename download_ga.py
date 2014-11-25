import os
import sys
import getopt
import datetime
import calendar
import time

import httplib2
import urllib2

import function_json
import function_db

from apiclient.discovery import build
from oauth2client.client import SignedJwtAssertionCredentials

now = datetime.datetime.now ()

reportdatestart = None
reportdateend = None
reportsfolder = "reports"
keysfolder = "keys"
connect_to = "Redshift"
query_only = False 
simulate_only = False
ga_max_results = 10000

recordfields = [
  "gaaccount",
  "gaproperty",
  "gapropertyname",
  "gaviewprofile",
  "gaid",
  "reportname",
  "date",
]

fieldstype = {} # to be populated by the db_column_type function

fieldstypetext = [
  "char",
  "text",
  "varchar",
  "nvarchar",
  "date",
  "datetime",
  "datetime2",
]


def connect_to_analytics (keyfilename, email):
  if simulate_only == False:
    print "Initiating Google Analytics connection"
    
    f = file (keysfolder + "/" + str (keyfilename), 'rb')
    key = f.read ()
    f.close ()
    credentials = SignedJwtAssertionCredentials (email, key, scope='https://www.googleapis.com/auth/analytics.readonly')
    http = httplib2.Http ()
    http = credentials.authorize (http)

    return build ('analytics', 'v3', http=http)

  else:
    print "Simulating connection to Google Analytics"
    print " => Email: " + email
    print " => Key: " + keyfilename
    return None

# /connect_to_analytics


def fetch_data (reportname, service, view_id, dimensions, metrics, start_date, end_date, start_index, max_results = ga_max_results):
  if simulate_only == False:
    print "Fetching " + reportname
    # Exponential backoff
    # https://developers.google.com/analytics/devguides/reporting/core/v3/coreErrors#backoff
    n = 1

    while True: # Retry loop
      try:
        arguments = {
          'ids': view_id, # Your Google Analytics table ID goes here
          'dimensions': dimensions,
          'metrics': metrics,
          'start_date': start_date,
          'end_date': end_date,
          'start_index' : start_index,
          'max_results' : max_results,
        }

        data_query = service.data().ga().get(**arguments)
        feed = data_query.execute()

        # Reset retry counter
        if n > 0:
          n = 0

        break # Break free of while True

      except urllib2.HTTPError, error:
        print error.__class__, unicode(error)

        if error.resp.reason in ['userRateLimitExceeded', 'quotaExceeded']:
          sec = (2 ** n) + random.random()
          print "Rate limit exceeded, retrying in %ss" % sec
          time.sleep(sec)
          n += 1
        else:
          raise

    if 'rows' not in feed:
      print "No results found"
      return

    data = []

    for row in feed['rows']:
      data.append (row)

    return data

  else:
    print "Simulate fetching " + reportname
    print view_id
    print dimensions
    print metrics
    print start_date
    print end_date
    print start_index
    print max_results
    return None

# /fetch_data


def get_fieldstype (dimensions, metrics, fieldstype, additional_fields_array = recordfields):
  fieldslist = []
  fieldslist.extend (dimensions.replace("ga:", "").split (","))
  fieldslist.extend (metrics.replace("ga:", "").split (","))
  fieldslist.extend (additional_fields_array)
  return function_db.db_column_type (fieldslist, fieldstype)
# /get_fieldstype


def process_file (filename):
  global fieldstype

  print " => " + filename
  
  reportdatestartstr = datetime_to_str (reportdatestart)
  reportdateendstr = datetime_to_str (reportdateend)
  print "Reporting date: " + reportdatestartstr + " to " + reportdateendstr

  jsonfile = open (filename, "r")
  jsondata = function_json.fromfile (jsonfile)
  
  if (jsondata != False):

    service = connect_to_analytics (jsondata["key_file"], jsondata["email_address"])

# The estorm Google Analytics JavaScript Object Notation structure:
# - email
# - key
# + reports
#   + report ID
#     - name
#     - dimensions
#     - metrics
# + accounts
#   + account name
#     + GA property ID
#       + GA property name
#       + Views
#         + view ID
#           - name
#           - date start
#           - date end
#           + reports
#             - report 1
#             - report 2
#             - report n

    for accountname, accountdetails in jsondata["accounts"].iteritems ():
      for accountpropid, accountproperty in accountdetails.iteritems ():
        #print "Account: " + accountname + " (" + accountpropid + ")"
        #print "Property: " + accountproperty["ga_property_name"]
        for viewid, viewproperties in accountproperty["views"].iteritems ():
          #print "View: " + viewproperties["ga_view"] + " (" + viewid + ")"
          reportstart = viewproperties["report_start"]
          reportend = viewproperties["report_end"]
          if reportend == "":
            reportend = reportdateendstr

          if reportdatestartstr >= reportstart and reportdateendstr <= reportend:
            print "Account: " + accountname + " (" + accountpropid + ")"
            print "Property: " + accountproperty["ga_property_name"]
            print "View: " + viewproperties["ga_view"] + " (" + viewid + ")"
            for ga_report in viewproperties["reports"]:
              reportname = jsondata["reports"][ga_report]["report_name"]
              dimensions = jsondata["reports"][ga_report]["dimensions"]
              metrics = jsondata["reports"][ga_report]["metrics"]
              fieldstype = get_fieldstype (dimensions, metrics, fieldstype)

              start_index = 1
              lap = 0
              results_holder = []

              while True:
                result = fetch_data (reportname, service, viewid, dimensions, metrics, reportdatestartstr, reportdateendstr, start_index)
                if result != None and result != False:
                  results_holder.append (result)
                  if len (results) == ga_max_results:
                    lap += 1
                    start_index = ga_max_results * lap
                else:
                  break


              print " ------- "
          else:
            print viewproperties["ga_view"]  + " (" + viewid + ") not within date range"
            print " ------- "

  else:
    print "Halt: the JSON got problem"

  jsonfile.close ()
  print filename + " process complete"
# /process_file


def scan_account_dir ():
  if len (os.listdir (reportsfolder)) > 0:
    filelist = []
    for file in os.listdir (reportsfolder):
      if (file.endswith (".json")):
        filelist.append (reportsfolder + "/" + file)
    return filelist
  else:
    return False

# /scan_account_dir

def check_and_process_files ():
  filelist = scan_account_dir ()
  if filelist != False and len (filelist) > 0:

    if function_db.db_setcredentials (connect_to) == False:
      sys.exit ()

    function_db.db_connect (query_only)

    print "Found " + str (len (filelist)) + " files:"
    for filename in filelist:
      process_file (filename)
    
    function_db.db_close (query_only)

  else:
    print "No report configuration .json files found in '" + accountfolder + "' folder."
    print "Abort."
    sys.exit ()

# /check_and_process_files


def datetime_from_str (datestr, formatstr = "%Y-%m-%d"):
  # https://docs.python.org/2/library/datetime.html#strftime-and-strptime-behavior
  try:
    return datetime.datetime.strptime (datestr, formatstr)
  except ValueError, e:
    print "Halt: Input date " + datestr + " got problem"
    return None
# /datetime_from_str


def datetime_to_str (datetimeobj, formatstr = "%Y-%m-%d"):
  return datetimeobj.strftime (formatstr)
# /datetime_to_str


def debug ():
  print reportdatestart
  print reportdateend
  print connect_to
  print query_only
  print simulate_only

def check_arguments (argv):
  global reportdatestart, reportdateend, connect_to, query_only, simulate_only

  helpstr = "Usage: python download_ga.py -y <year> -m <month> -d <day> -c <db connection name> -q -s (all parameters are optional)"

  inputday = ""
  inputmonth = ""
  inputyear = ""

  try:
    opts, args = getopt.getopt (argv, "hy:m:d:c:qs", ["year=", "month=", "day=", "connect_to", "query_only", "simulate_only"])
  except getopt.GetoptError:
    print helpstr
    sys.exit (2)

  for opt, arg in opts:
    if opt == '-h':
      print helpstr
      sys.exit ()
    elif opt in ("-y", "--year"):
      inputyear = arg
    elif opt in ("-m", "--month"):
      inputmonth = arg
    elif opt in ("-d", "--day"):
      inputday = arg
    elif opt in ("-c", "--connect_to"):
      connect_to = arg
    elif opt in ("-q", "--query_only"):
      query_only = True
    elif opt in ("-s", "--simulate_only"):
      query_only = True
      simulate_only = True

  if not inputyear == "" or not inputmonth == "" or not inputday == "":
    if inputyear == "":
      inputyear = str (now.year)

    if inputmonth == "":
      inputmonth = str (now.month)

    if not inputday == "":
      reportdatestart = reportdateend = datetime_from_str (inputyear + "-" + inputmonth + "-" + inputday)

    if not inputmonth == "" and inputday == "":
      thismonthrange = calendar.monthrange (int (inputyear), int (inputmonth))
      reportdatestart = datetime_from_str (inputyear + "-" + inputmonth + "-1")
      reportdateend = datetime_from_str (inputyear + "-" + inputmonth + "-" + str (thismonthrange[1]))

  if reportdatestart == None and reportdateend == None:
    reportdatestart = reportdateend = now + datetime.timedelta (days=-1)

  # debug ()
# /check_arguments

def main ():
  print "estorm International - Google Analytics Report Download utility"
  print "Now: " + str (now)
  check_arguments (sys.argv[1:])
  check_and_process_files ()

  print "Done"

main ()
