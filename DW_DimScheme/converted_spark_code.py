from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Initialize Spark Session
spark = SparkSession.builder \
    .appName("DW_DimScheme") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .getOrCreate()

def dw_dim_scheme():
    """
    DW_DimScheme stored procedure converted to Spark
    Merges scheme data from staging tables into DimScheme dimension table
    """
    
    # Step 1: Create source data with NA record and staging data
    spark.sql("""
        CREATE OR REPLACE TEMPORARY VIEW source_data AS
        SELECT
            'NA' AS SCHEME_CODE,
            'NA' AS SCHEME_NAME,
            'NA' AS SCH_SHORTNAME,
            'NA' AS SCHEMECUSIPNo,
            'NA' AS ASSET_CLASS,
            'NA' AS SCHEME_TYPE,
            'NA' AS AMFI_CODE,
            'NA' AS SUBFUNDC,
            'NA' AS LINK_SCHEME_CODE,
            '1900-01-01' AS OPEN_DT,
            '1900-01-01' AS CLOSE_DT,
            '1900-01-01' AS ALLOT_DT,
            '1900-01-01' AS LOCKDATE,
            0 AS COMMIT_SCN,
            'NA' AS PLAN_TYPE,
            'NA' AS ASSET_CLASS1,
            0 AS MainSchemeSKID,
            'NA' AS TYPE,
            'NA' AS TYPE_SMS,
            'NA' AS TYPE_NEW,
            'NA' AS TYPE_SMS_FINANCE,
            'NA' AS SEBI_SCHEME_CLASS
        
        UNION
        
        SELECT
            a.SCHCODE AS SCHEME_CODE,
            a.SCHNAME AS SCHEME_NAME,
            a.SHORT_NAME AS SCH_SHORTNAME,
            a.SCHEME_CUSIP_NO AS SCHEMECUSIPNo,
            a.ASSET_CLASS,
            a.SCHEME_TYPE,
            a.AMFI_CODE,
            a.SUBFUNDC,
            a.LINK_SCHEME_CODE,
            a.OPEN_DT,
            a.CLOSE_DT,
            a.ALLOT_DT,
            a.LOCKDATE,
            a.COMMIT_SCN,
            a.PLAN_TYPE,
            CASE 
                WHEN a.SCHEME_TYPE = 'ETF' AND a.ASSET_CLASS = 'EQUITY' THEN 'ETF' 
                ELSE a.ASSET_CLASS 
            END AS ASSET_CLASS1,
            COALESCE(b.MainSchemeSKID, 0) AS MainSchemeSKID,
            COALESCE(c.TYPE, 'NA') AS TYPE,
            CASE 
                WHEN c.SCH_TYPE = 'Balanced' THEN 'BL'
                WHEN c.SCH_TYPE = 'ETF' THEN 'ET'
                WHEN c.SCH_TYPE = 'Ultra Liquid' THEN 'DB'
                WHEN c.SCH_TYPE = 'cash' THEN 'LQ' 
                ELSE
                    CASE c.TYPE 
                        WHEN 'Equity' THEN 'EQ'
                        WHEN 'Balanced' THEN 'BL'
                        WHEN 'Debt' THEN 'DB'
                        WHEN 'Liquid' THEN 'LQ'
                        WHEN 'ETF' THEN 'ET'
                        ELSE COALESCE(c.TYPE, 'NA')
                    END
            END AS TYPE_SMS,
            CASE 
                WHEN a.SCHEME_TYPE = 'ETF' THEN 'ETF'
                WHEN (a.SCHEME_TYPE = 'FOF-Domestic' OR a.SCHEME_TYPE = 'FOF-Overseas') THEN 'Others' 
                ELSE COALESCE(c.TYPE, 'NA')  
            END AS TYPE_NEW,
            CASE 
                WHEN c.SCH_TYPE IN ('Balanced', 'ETF') THEN c.SCH_TYPE
                WHEN c.SCH_TYPE = 'Ultra Liquid' THEN 'Debt'
                WHEN c.SCH_TYPE = 'cash' THEN 'Liquid' 
                ELSE
                    CASE 
                        WHEN c.TYPE IN ('Equity', 'Balanced', 'Debt', 'Liquid', 'ETF') THEN c.TYPE
                        ELSE COALESCE(c.TYPE, 'NA')
                    END
            END AS TYPE_SMS_Finance,
            d.SEBI_SCHEME_CLASS
        FROM stg_SPXSCHEME_SETUP a
        LEFT JOIN DimSchemeMain b ON a.SCHEME_CUSIP_NO = b.MainSchemeCode
        LEFT JOIN stg_SchemeMaster c ON a.SCHEME_TYPE = c.SCH_TYPE
        LEFT JOIN stg_sha_SCHEME_SETUP d ON d.SCHCODE = a.SCHCODE
    """)
    
    # Step 2: Perform MERGE operation using Spark SQL
    spark.sql("""
        MERGE INTO DimScheme AS target
        USING source_data AS source
        ON target.SCHEME_CODE = source.SCHEME_CODE
        WHEN MATCHED THEN
            UPDATE SET
                target.SCHEME_NAME = source.SCHEME_NAME,
                target.SCH_SHORTNAME = source.SCH_SHORTNAME,
                target.SCHEMECUSIPNo = source.SCHEMECUSIPNo,
                target.ASSET_CLASS = source.ASSET_CLASS,
                target.SCHEME_TYPE = source.SCHEME_TYPE,
                target.AMFI_CODE = source.AMFI_CODE,
                target.SUBFUNDC = source.SUBFUNDC,
                target.LINK_SCHEME_CODE = source.LINK_SCHEME_CODE,
                target.OPEN_DT = source.OPEN_DT,
                target.CLOSE_DT = source.CLOSE_DT,
                target.ALLOT_DT = source.ALLOT_DT,
                target.LOCKDATE = source.LOCKDATE,
                target.COMMIT_SCN = source.COMMIT_SCN,
                target.PLAN_TYPE = source.PLAN_TYPE,
                target.ASSET_CLASS1 = source.ASSET_CLASS1,
                target.MainSchemeSKID = source.MainSchemeSKID,
                target.TYPE = source.TYPE,
                target.TYPE_SMS = source.TYPE_SMS,
                target.TYPE_NEW = source.TYPE_NEW,
                target.TYPE_SMS_Finance = source.TYPE_SMS_Finance,
                target.SEBI_SCHEME_CLASS = source.SEBI_SCHEME_CLASS
        WHEN NOT MATCHED THEN
            INSERT (
                SCHEME_CODE, SCHEME_NAME, SCH_SHORTNAME, SCHEMECUSIPNo, ASSET_CLASS, SCHEME_TYPE,
                AMFI_CODE, SUBFUNDC, LINK_SCHEME_CODE, OPEN_DT, CLOSE_DT, ALLOT_DT, LOCKDATE,
                COMMIT_SCN, PLAN_TYPE, ASSET_CLASS1, MainSchemeSKID, TYPE, TYPE_SMS, TYPE_NEW,
                TYPE_SMS_Finance, SEBI_SCHEME_CLASS
            )
            VALUES (
                source.SCHEME_CODE, source.SCHEME_NAME, source.SCH_SHORTNAME, source.SCHEMECUSIPNo,
                source.ASSET_CLASS, source.SCHEME_TYPE, source.AMFI_CODE, source.SUBFUNDC,
                source.LINK_SCHEME_CODE, source.OPEN_DT, source.CLOSE_DT, source.ALLOT_DT,
                source.LOCKDATE, source.COMMIT_SCN, source.PLAN_TYPE, source.ASSET_CLASS1,
                source.MainSchemeSKID, source.TYPE, source.TYPE_SMS, source.TYPE_NEW,
                source.TYPE_SMS_Finance, source.SEBI_SCHEME_CLASS
            )
    """)
    
    # Step 3: Apply specific Type updates for individual scheme SKIDs
    # FMP updates
    fmp_scheme_ids = ['306', '309', '1592', '1593', '1594', '1595', '1596', '1597', '1598', '1599', 
                      '1600', '1601', '1602', '1603', '1604', '1605', '1606', '1607', '1608', '1609', 
                      '1610', '1611', '1612', '1613', '1683', '1684', '1685', '1686', '1687', '1688', 
                      '1689', '1690', '1691', '1692', '1693', '1694', '1695', '1696', '1697', '1698', 
                      '1699', '1700', '1701', '1702', '1703', '1704', '1705', '1706', '1707', '1708', 
                      '1709', '1710', '1711', '1712', '1713', '1714', '1715', '1716', '1717', '1718', 
                      '1719', '1720', '1721', '1722', '1723', '1724', '1725', '1726', '1727', '1728', 
                      '1729', '1730', '1731', '1732', '1733', '1734', '1735', '1736', '1737', '1738', 
                      '1739', '1740', '1741', '1742', '1743', '1744', '1745', '1746', '1747', '1748', 
                      '1749', '1750', '1751', '1752', '1753', '1754', '1755', '1756', '1757', '1759', 
                      '1760', '1761', '1762', '1763', '1764', '1765', '1766', '1767', '1768', '1769', 
                      '1770', '1771', '1772', '1773', '1774', '1775', '1776', '1777', '1778', '1779', 
                      '1780', '1781', '1782', '1783', '1784', '1785', '1786', '1787', '1788', '1789', 
                      '1790', '1791', '1792', '1793', '1794', '1795', '1796', '1797', '1798', '1799', 
                      '1800', '1801', '1802', '1803', '1804', '1805', '1806', '1807', '1808', '1809', 
                      '1810', '1811', '1812', '1813', '1814', '1815', '1816', '1817', '1818', '1819', 
                      '1820', '1821', '1822', '1823', '1824', '1826', '1827', '1828', '1829', '1830', 
                      '1831', '1832', '1833', '1834', '1835', '1836', '1838', '1839', '1840', '1841', 
                      '1842', '1843', '1844', '1845', '1846', '1847', '1848', '1849', '1850', '1851', 
                      '1852', '1853', '1854', '1855', '1856', '1857', '1858', '1859', '1860', '1861', 
                      '1862', '1863', '1864', '1865', '1866', '1867', '1868', '1869', '1870', '1871', 
                      '1872', '1873', '1874', '1875', '1876', '1877', '1879', '1880', '1881', '1882', 
                      '1883', '1884', '1885', '1886', '1888', '1889', '1890', '1891', '1893', '1894', 
                      '1895', '1896', '1897', '1898', '1899', '1900', '1901', '1902', '1903', '1904', 
                      '1905', '1906', '1907', '1908', '1909', '1910', '1911', '1912', '1913', '1914', 
                      '1915', '1916', '1917', '1918', '1919', '1920', '1921', '1922', '1923', '1924', 
                      '1925', '1926', '1927', '1928', '1929', '1930', '1931', '1932', '1933', '1934', 
                      '1935', '1936', '1937', '1938', '1939', '1940', '1941', '1942', '1943', '1944', 
                      '1945', '1946', '1947', '1948', '1949', '1950', '1951', '1952', '1953', '1958', 
                      '1959', '1960', '1961', '1962', '1963', '1964', '1965', '1966', '1967', '1968', 
                      '1970', '1971', '1972', '1973', '1974', '1975', '1976', '1977', '1978', '1979', 
                      '1980', '1981', '1983', '1984', '1985', '1986', '1987', '1988', '1989', '1990', 
                      '1991', '2012', '2017', '2022', '2027', '2032', '2037', '2046', '2047', '2056', 
                      '2057', '2067', '2076', '2077', '2086', '2087', '2094', '2111', '2116', '2123', 
                      '2128', '2129', '2138', '2143', '2152', '2153', '2164', '2169', '2170', '2179', 
                      '2188', '2201', '2202', '2218', '2219', '2228', '2233', '2235', '2246', '2248', 
                      '2266', '2267', '2271', '2276', '2285', '2290', '2295', '2296', '2300', '2309', 
                      '2314', '2320', '2321', '2322', '2323', '2324', '2329', '2337', '2338', '2347', 
                      '2352', '2357', '2362', '2363', '2372', '2377', '2385', '2389', '2398', '2399', 
                      '2404', '2413', '2414', '2427', '2428', '2433', '2440']
    
    for scheme_id in fmp_scheme_ids:
        spark.sql(f"UPDATE DimScheme SET Type = 'FMP' WHERE SCHEMESKID = '{scheme_id}'")
    
    # EQUITY updates
    equity_scheme_ids = ['1057', '1058', '1060', '1614', '1615', '1616', '1640', '1641', '1643', '1644', 
                         '1645', '1646', '1647', '1649', '1651', '1652', '1670', '1671', '1672', '1673', 
                         '1674', '1675', '1677', '1678', '1681', '1837', '1955', '1956', '1957', '1969', 
                         '1992', '1993', '1998', '2007', '2062', '2118', '2159', '2319']
    
    for scheme_id in equity_scheme_ids:
        spark.sql(f"UPDATE DimScheme SET Type = 'EQUITY' WHERE SCHEMESKID = '{scheme_id}'")
    
    # DEBT updates
    debt_scheme_ids = ['1059', '1631', '1632', '1633', '1634', '1635', '1636', '1637', '1638', '1639', 
                       '1650', '1653', '1654', '1655', '1658', '1660', '1661', '1662', '1663', '1665', 
                       '1666', '1667', '1668', '1669', '1679', '1680', '1758', '1878', '1887', '1892', 
                       '1954', '1982', '1994', '1995', '1996', '1999', '2000', '2001']
    
    for scheme_id in debt_scheme_ids:
        spark.sql(f"UPDATE DimScheme SET Type = 'DEBT' WHERE SCHEMESKID = '{scheme_id}'")
    
    # Debt (lowercase) updates
    debt_lower_scheme_ids = ['1061', '1062', '1063', '2239', '2268', '2297', '2330', '2378', '2386', '2434']
    
    for scheme_id in debt_lower_scheme_ids:
        spark.sql(f"UPDATE DimScheme SET Type = 'Debt' WHERE SCHEMESKID = '{scheme_id}'")
    
    # Cash updates
    cash_scheme_ids = ['1656', '1659']
    
    for scheme_id in cash_scheme_ids:
        spark.sql(f"UPDATE DimScheme SET Type = 'Cash' WHERE SCHEMESKID = '{scheme_id}'")
    
    # NA updates
    na_scheme_ids = ['1642', '2002', '2089']
    
    for scheme_id in na_scheme_ids:
        spark.sql(f"UPDATE DimScheme SET Type = 'NA' WHERE SCHEMESKID = '{scheme_id}'")
    
    # Step 4: Final update for ShortName and Sebi_Category
    spark.sql("""
        UPDATE DimScheme 
        SET 
            ShortName = CASE 
                WHEN B.short_name LIKE '%Ret%' THEN 'Retirement Fund' 
                ELSE B.short_name 
            END,
            Sebi_Category = B.SEBI_categorization
        FROM DimScheme A
        LEFT JOIN DimUnique_schemecus_Name B ON A.SCHEMECUSIPNo = B.Scheme_Code
    """)

if __name__ == "__main__":
    dw_dim_scheme()
    spark.stop()