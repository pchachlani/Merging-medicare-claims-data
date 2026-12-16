/* cap input rows for the captured run */
options obs=100;

/* mock inputs standing in for the author's libraries (all pointed at WORK) */
libname cmn (work);
libname rf (work);
libname cm (work);
libname p4p (work);
libname out (work);
libname temp (work);
libname union (work);

data betos_cd;
	length betos $3;
	input betos $;
	datalines;
M1A
P1A
T1A
;
run;

data chronic_episodes;
	length link_id 8 epi_group_id 8 epi_group_name $200 episode_id 8 grouping_start_dt 8;
	format grouping_start_dt date9.;
	input link_id epi_group_id epi_group_name :$20. episode_id grouping_start_dt :date9.;
	datalines;
1 10 Diabetes 101 01JAN2020
1 10 Diabetes 102 01JUL2020
2 20 COPD 201 15FEB2020
3 10 Diabetes 301 10MAR2020
4 30 Heart_failure 401 05MAY2020
;
run;

data dgn_codes;
	length dgns_cd $8;
	input dgns_cd $;
	datalines;
E119
J449
I509
;
run;

data ip_stays;
	length link_id 8 dgns_cd $8 betos_cd $3;
	input link_id dgns_cd $ betos_cd $;
	datalines;
1 E119 M1A
2 J449 M1A
5 E119 P1A
;
run;

data sn;
	length link_id 8 dgns_cd $8 betos_cd $3;
	input link_id dgns_cd $ betos_cd $;
	datalines;
3 E119 T1A
3 Z000 T1A
;
run;

data hhl;
	length link_id 8 dgns_cd $8 betos_cd $3;
	input link_id dgns_cd $ betos_cd $;
	datalines;
4 I509 M1A
1 Z000 M1A
;
run;

data pb;
	length link_id 8 dgns_cd $8 betos_cd $3;
	input link_id dgns_cd $ betos_cd $;
	datalines;
1 E119 P1A
2 I509 P1A
4 I509 P1A
;
run;

data opl;
	length link_id 8 dgns_cd $8 betos_cd $3;
	input link_id dgns_cd $ betos_cd $;
	datalines;
2 J449 T1A
9 J449 T1A
;
run;
