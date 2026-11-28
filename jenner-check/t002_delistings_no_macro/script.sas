/* mock CRSP extracts so the script can run without a WRDS connection */
libname crsp ".";
data crsp.msf;
    input permno date :date9. ret;
    format date date9.;
    datalines;
10001 31JAN2003 0.02
10001 28FEB2003 -0.01
10001 31MAR2003 0.05
10002 31JAN2003 0.01
10002 28FEB2003 0.03
10002 31MAR2003 .
10003 31JAN2003 -0.04
10003 28FEB2003 0.02
10004 31JAN2003 0.00
10004 28FEB2003 -0.20
10005 31JAN2003 0.07
10005 28FEB2003 0.01
10006 31JAN2003 0.03
10006 28FEB2003 .
;
run;
data crsp.mse;
    input permno date :date9. dlstcd dlpdt :date9. dlret;
    format date dlpdt date9.;
    datalines;
10002 31MAR2003 233 31MAR2003 .
10003 28FEB2003 233 15FEB2003 -0.10
10004 28FEB2003 400 28FEB2003 -0.30
10005 28FEB2003 400 28FEB2003 .
10006 28FEB2003 500 28FEB2003 -0.45
;
run;
data crsp.dse;
    input permno date :date9. dlstcd dlpdt :date9. dlret;
    format date dlpdt date9.;
    datalines;
20001 15JAN2002 233 16JAN2002 0.05
20002 10FEB2002 233 11FEB2002 0.08
20003 05MAR2002 233 06MAR2002 0.02
20004 20APR2002 233 21APR2002 0.06
20005 02JUN2002 400 03JUN2002 -0.40
20006 12JUL2002 400 13JUL2002 -0.55
20007 22AUG2002 400 23AUG2002 -0.30
20008 03SEP2002 400 04SEP2002 -0.45
20009 14OCT2002 500 15OCT2002 -0.10
20010 25NOV2002 500 26NOV2002 0.12
20011 09DEC2002 500 10DEC2002 -0.05
20012 19DEC2002 500 20DEC2002 0.07
;
run;

************************************************************;
**** NEXT, WITHOUT THE MACRO (much of this code is contained in the macro;



* The dataset with monthly return data;
proc sql;
    create table monthlyreturns as
	select permno, date, ret
	from crsp.msf
	where year(date)=2003 and permno<12000; *an arbitrary restriction of the sample for illustration purposes;

* The monthly delisting dataset;
data delist;
    set crsp.mse;
    where dlstcd > 199;
    keep permno date dlstcd dlpdt dlret;
run;

* Compute replacement values for missing delisting returns;
* using daily delisting returns;
proc sql;
    create table rvtemp as
	select * from crsp.dse
	where dlstcd > 199 and 1960 le year(DATE) le 2020
	order by dlstcd;
        * modify year range as needed;

proc univariate data=rvtemp noprint;
    var dlret;
    output out=rv mean=mean_dlret probt=mean_pvalue;
    * could use median=median_dlret probm=median_pvalue;
    * if you do not like mean delisting returns as the replacement value;
    by dlstcd;
run;

* require replacement values to be statistically significant;
data rv;
    set rv;
    if mean_pvalue le 0.05 then rv = mean_dlret; * adjust p-value as desired;
    else rv = 0; * adjust as desired;
    keep dlstcd rv;
run;

* Merge replacement values with delisting returns;

proc sql;
    create table delist as
	select a.*, b.rv
	from delist a left join rv b
	on a.dlstcd = b.dlstcd;

proc sql;
    create table monthlyreturns as
	select a.*, b.dlret, b.dlstcd, b.rv, b.date as dldate, b.dlpdt
	from monthlyreturns a left join delist b
	on (a.permno = b.permno)
	and (month(a.date)= month(b.date))
	and (year(a.date) = year(b.date));
    quit;
    

data monthlyreturns;
    set monthlyreturns;
    ret_orig = ret;
    
    ** First, use replacement values where necessary;
    if not missing(dlstcd) and missing(dlret) then dlret=rv;
    * note, this will happen when the delisting occurs on the last day of the month;
    * and ret is not missing, but the delisting return is unknown;

    else if not missing(dlstcd) and dlpdt le dldate and not missing(dlret) then dlret=(1+dlret)*(1+rv)-1;
    * If delisting return is a partial month return, it is identified;
    * by CRSP by the dlpdt being set to a date less than or equal to;
    * the delisting date;
    * Could use a single replacement value as in Shumway, like -0.35. (Sloan, 1996, used -1.0);
    * would only do single replacement value for a subset of delisting codes > 499;

    ** Second, incorporate delistings into monthly return measure;
    if not missing(dlstcd) and missing(ret) then ret=dlret;
    else if not missing(dlstcd) and not missing(ret) then ret=(1+ret)*(1+dlret)-1;
run;

proc print;
run;
