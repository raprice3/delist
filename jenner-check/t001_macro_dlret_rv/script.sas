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

%* This macro creates a dataset that contains each delisting return;
%* For delistings with missing delisting returns, a replacement value is computed;
%* as the average delisting return of similar delistings (i.e., same three-digit delisting code);
%* This macro is used in the portret macro;

%* The output file is named "dlret" in the work directory by default;
%* If a library/filename is provided, then you can save this dataset for multiple executions of;
%* the portret macro, e.g. out=st1.dlret;

%* freq is the frequency of return data, either daily (freq=d) or monthly (freq=m), corresponding;
%* to the daily and monthly stock event files (dse, mse) that contain delisting information;

%* Note that whenever a delisting occurs, there is a record (may be;
%* missing return) in the  msf/dsf file.  If not so, some delisting;
%* returns would not merge, and we would have to create a separate;
%* file of delistings that did not merge, and stack the datasets;
%* together. Fortunately this is not necessary.;

%* The next proc sql statement shows this;
%* proc sql;
%*     select d.*, r.dlret as dlretret, r.ret, r.date;
%*         from dlret d left join ret r;
%*         on d.permno=r.permno and month(d.dldate)=month(r.date);
%*         where year(d.dldate)=1991;


%macro dlret_rv(out=work.dlret,freq=m,weeklib=);
    
proc sql;
    %* replacement values for missing delisting returns;
    create table rv as
    select dlstcd, avg(dlret) as rv, prt(dlret) as pvalue
    from crsp.dse
    where dlret not in (. .S) and dlstcd ne . and dlstcd > 199
    group by dlstcd;

    %* must use dse, not mse, because mse contains partial month returns;
    %* while dse only contains delisting returns;

    %* Note that there are some dlstcds that do not have any delisting;
    %* returns.  For example, 470 and 480 have either missing dlret or;
    %* only partial monthly returns.;
    %* In this code, i leave observations with missing dlret and no valid;
    %* rv missing.;

    %* Also note that code 550 has a distribution where 10% of delistings;
    %* are -1 return, many are 0 return and some are positive.  Average and;
    %* median are 0 (or insignificant);
    %* However, there are several very large positive returns, around 1200%;
    %* I choose not to winsorize these (Positive returns), and just use 0 as;
    %* the replacement value since it is the mean and median;
quit;

%* set replacement value to 0 if rv is insignificant at 10 pct level;
data rv;
    set rv;
    if pvalue > 0.1 then rv=0;
run;

%if "&freq"="w" %then %do;
    proc sql;
	%* select all delistings from the event file;
	create table dlret as
	    select permno, date, dlpdt, dlstcd, dlret
	    from &weeklib..&freq.se
	    where dlstcd > 199;

    %end;
    %else %do;

    proc sql;
	%* select all delistings from the event file;
	create table dlret as
	    select permno, date, dlpdt, dlstcd, dlret
	    from crsp.&freq.se
	    where dlstcd > 199;
    %end;


proc sql;   
    %* merge the replacement value with the dlret file;
    create table dlret as
    select d.*, r.rv 
    from dlret d left join rv r
    on d.dlstcd = r.dlstcd;
quit;

%* If the monthly delisting return is a partial month return then;
%* compound the rv with pmr.  If monthly delisting return is missing,;
%* set dlret=rv;

data dlret;
    set dlret;
    %* partial month returns exclude delistings, identified by dlpdt le date, include rv;
    if (not missing(dlpdt) and dlpdt le date) and not missing(dlret) and not missing(rv) then dlret2 = (1+dlret)*(1+rv)-1;

    %* in some cases rv is missing but dlret is not (contains partial month return);
    %* so use partial month return and assume dlret=0;
    else if (not missing(dlpdt) and dlpdt le date) and not missing(dlret) and missing(rv) then dlret2 = dlret;

    else if (dlpdt > date) and (missing(dlret)) then dlret2=rv;

    %*there are a fair number of delistings with missing dlpdt;
    else if missing(dlpdt) and missing(dlret) then dlret2=rv;

    %* There are some missing dlret with missing code .T (not trading on exchange);
    %* and .P (price not available for 10 days);
    %* It is most likely that these wont merge anyway, but I assign these to rv;
    else if dlret in (.T .P) then dlret2=rv;

    else dlret2=dlret;
    %* This takes care of most delistings.  There are still a few with missing dlret;
    %* and rv is missing.  These will effectively be excluded from the sample;

run;

data &out;
    set dlret;
run;

%mend;

* This code shows how to incorporate delistings into monthly return data;
* following following Beaver, McNichols, and Price (2007, JAE);

* Note: to merge delistings with daily return data, it is relatively simple;
* because daily delisting returns do not have "partial month returns" as does;
* the monthly file.  So you do not need to use the dlpdt le dldate test to;
* know if a daily delisting return is truly missing;
* If a daily delisting return is missing, set it equal to the replacement value;
* Also, if there is a daily delisting return, the daily stock return will be;
* missing, so you just need to set ret=dlret;

************************************************************;
**** FIRST, WITH THE MACRO;

proc sql;
    create table monthlyreturns as
	select permno, date, ret
	from crsp.msf
	where year(date)=2003 and permno<12000; *an arbitrary restriction of the sample for illustration purposes;

%dlret_rv(out=dlret,freq=m);

proc sql;
    create table monthlyreturns as
        select a.*, d.dlret2, d.dlstcd
        from monthlyreturns a left join dlret d
        on a.permno=d.permno and month(a.date)=month(d.date) and year(a.date)=year(d.date)
        order by a.permno, a.date;

data monthlyreturns;
    set monthlyreturns;
    if not missing(dlret2) then do;
        if not missing(ret) then ret=(1+ret)*(1+dlret2)-1;
        else if missing(ret) then ret=dlret2;
        end;
run;

* Sample Output
/*
The MEANS Procedure

Variable    Label         N            Mean         Std Dev         Minimum         Maximum
-------------------------------------------------------------------------------------------
RET         Returns    3859       0.0418905       0.1820073      -0.9913043       5.1785717
ret_orig               3842       0.0429354       0.1800152      -0.5890411       5.1785717
dlret2                   20      -0.1684432       0.3543438      -0.9913043       0.3333333
-------------------------------------------------------------------------------------------
*/

************************************************************;
**** NEXT, WITHOUT THE MACRO (much of this code is contained in the macro;

proc print data=monthlyreturns; run;
