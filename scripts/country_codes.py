inverse = ['Australia', 'Euro', 'Ireland', 'New Zealand', 'United Kingdom']

country_codes = {   'Australia': ['DEXUSAL','EXUSAL','AEXUSAL'],
                    'Austria':['','EXAUUS',''],
                    'Belgium':['','EXBEUS',''],
                    'Brazil':['DEXBZUS','EXBZUS','AEXBZUS'],
                    'Canada':['DEXCAUS','EXCAUS','AEXCAUS'],
                    'China':['DEXCHUS','EXCHUS','AEXCHUS'],
                    'Denmark':['DEXDNUS','EXDNUS','AEXDNUS'],
                    'Euro':['DEXUSEU','EXUSEU','AEXUSEU'],
                    'Finland':['','EXFNUS',''],
                    'France':['','EXFRUS',''],
                    'Germany':['','EXGEUS',''],
                    'Greece':['','EXGRUS',''],
                    'Hong Kong':['DEXHKUS','EXHKUS','AEXHKUS'],
                    'India':['DEXINUS','EXINUS','AEXINUS'],
                    'Ireland':['','EXUSIR',''],
                    'Italy':['','EXITUS',''],
                    'Japan':['DEXJPUS','EXJPUS','AEXJPUS'],
                    'Malaysia':['DEXMAUS','EXMAUS','AEXMAUS'],
                    'Mexico':['DEXMXUS','EXMXUS','AEXMXUS'],
                    'Netherlands':['','EXNEUS',''],
                    'New Zealand':['DEXUSNZ','EXUSNZ','AEXUSNZ'],
                    'Norway':['DEXNOUS','EXNOUS','AEXNOUS'],
                    'Portugal':['','EXPOUS',''],
                    'Singapore':['DEXSIUS','EXSIUS','AEXSIUS'],
                    'South Africa':['DEXSFUS','EXSFUS','AEXSFUS'],
                    'South Korea':['DEXKOUS','EXKOUS','AEXKOUS'],
                    'Spain':['','EXSPUS',''],
                    'Sri Lanka':['','EXSLUS',''],
                    'Sweden':['DEXSDUS','EXSDUS','AEXSDUS'],
                    'Switzerland':['DEXSZUS','EXSZUS','AEXSZUS'],
                    'Taiwan':['DEXTAUS','EXTAUS','AEXTAUS'],
                    'Thailand':['DEXTHUS','EXTHUS','AEXTHUS'],
                    'United Kingdom':['DEXUSUK','EXUSUK',''],
                    'Venezuela':['DEXVZUS','EXVZUS','AEXVZUS']
                }


# Federal Reserve H.10 series for each country with a daily rate (FRED's DEX series are copies of these).
# RXI$US_ series are US dollars per unit of the currency (inverted below, as FRED's are); RXI_ series are units per dollar.
h10_series = {
    'Australia': 'RXI$US_N.B.AL', 'Brazil': 'RXI_N.B.BZ', 'Canada': 'RXI_N.B.CA', 'China': 'RXI_N.B.CH',
    'Denmark': 'RXI_N.B.DN', 'Euro': 'RXI$US_N.B.EU', 'Hong Kong': 'RXI_N.B.HK', 'India': 'RXI_N.B.IN',
    'Japan': 'RXI_N.B.JA', 'Malaysia': 'RXI_N.B.MA', 'Mexico': 'RXI_N.B.MX', 'New Zealand': 'RXI$US_N.B.NZ',
    'Norway': 'RXI_N.B.NO', 'Singapore': 'RXI_N.B.SI', 'South Africa': 'RXI_N.B.SF', 'South Korea': 'RXI_N.B.KO',
    'Sri Lanka': 'RXI_N.B.SL', 'Sweden': 'RXI_N.B.SD', 'Switzerland': 'RXI_N.B.SZ', 'Taiwan': 'RXI_N.B.TA',
    'Thailand': 'RXI_N.B.TH', 'United Kingdom': 'RXI$US_N.B.UK', 'Venezuela': 'RXI_N.B.VES',
}
