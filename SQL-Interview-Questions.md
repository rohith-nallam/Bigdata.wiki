How do you delete duplicates using row_number()  

select *,row_number() over(partition by all columns) from table?

  