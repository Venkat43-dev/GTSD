import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, GoogleCloudOptions

def packed_decimal_to_ascii(packed_bytes):
  # Unpack COMP-3 (packed decimal) to ASCII string
  # Each nibble (4 bits) is a digit, last nibble is sign
  digits = []
  for i in range(len(packed_bytes)):
    byte = packed_bytes[i]
    if i == len(packed_bytes) - 1:
      # Last byte: high nibble is digit, low nibble is sign
      digits.append(str((byte & 0xF0) >> 4))
      sign = byte & 0x0F
      if sign == 0x0D:  # Negative
        sign_char = '-'
      else:  # Assume positive for 0x0C or 0x0F
        sign_char = ''
    else:
      digits.append(str((byte & 0xF0) >> 4))
      digits.append(str(byte & 0x0F))
  return sign_char + ''.join(digits)

def process_record(record):
  # Example: record is bytes, field at bytes 5-8 (index 4:8)
  packed_field = record[4:8]
  ascii_value = packed_decimal_to_ascii(packed_field)
  # Replace packed field with ASCII in output (example)
  output = record[:4] + ascii_value.encode() + record[8:]
  return output.decode(errors='ignore')  # Or format as needed

def run():
  options = PipelineOptions(
    runner='DataflowRunner',  # Or 'DirectRunner' for local, DataflowRunner for GCP  
    project='wrk-pre-wrk01-svp-d5c5dd',
    region = 'EU',
    temp_location='gs://cards-gtsd-output/temp'
  )
  input_path = 'gs://ew2-wrk-pre-wrk01-svp--sbk-gtsdf/gtsd-files/GTSD_TEST_FILE_20250725.csv'  # Update with your input file path
  output_path = 'output1.txt'

  with beam.Pipeline(options=options) as p:
    (
      p
      | 'Read' >> beam.io.ReadFromText(input_path, coder=beam.coders.BytesCoder())
      | 'Convert' >> beam.Map(process_record)
      | 'Write' >> beam.io.WriteToText(output_path)
    )

if __name__ == '__main__':
  run()