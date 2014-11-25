import httplib2
import urllib2

import function_json

from apiclient.discovery import build
from oauth2client.client import SignedJwtAssertionCredentials

def connect_to_analytics ():
  f = file ('keys/estorm_car-0018aceeff70.p12', 'rb')
  key = f.read ()
  f.close ()
  credentials = SignedJwtAssertionCredentials ('38414000887-j9oivd4h230iorcko70fvvvp6iv5h00m@developer.gserviceaccount.com',key,scope='https://www.googleapis.com/auth/analytics.readonly')
  http = httplib2.Http ()
  http = credentials.authorize (http)

  return build ('analytics', 'v3', http=http)

def fetch_data (service):
  # Exponential backoff
  # https://developers.google.com/analytics/devguides/reporting/core/v3/coreErrors#backoff
  n = 1

  while True: # Retry loop
    try:
      # See this URL for a full list of possible dimensions and metrics
      # https://developers.google.com/analytics/devguides/reporting/core/dimsmets
      arguments = {
        'ids': 'ga:94122324', # Your Google Analytics table ID goes here

        'dimensions': 'ga:pagePath',
        'metrics': 'ga:pageviews',
        'start_date': '2014-11-20',
        'end_date': '2014-11-20',
        'start_index' : 1,
        'max_results' : 9999, # Max of 10,000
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

def main ():
  service = connect_to_analytics ()
  result = fetch_data (service)
  for row in result:
    print row
  print str (len (result)) + " records found"

main ()
