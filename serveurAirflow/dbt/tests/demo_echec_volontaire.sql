-- Échoue s'il existe au moins une période : sert à voir un échec
select * from {{ ref('demo_valeurs_par_periode') }} where nb_valeurs  0